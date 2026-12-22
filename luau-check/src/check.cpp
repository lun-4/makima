// The Luau type checker behind a C surface. See the README for its origin.

#include "Luau/BuiltinDefinitions.h"
#include "Luau/Config.h"
#include "Luau/Error.h"
#include "Luau/ExperimentalFlags.h"
#include "Luau/Frontend.h"

#include <cstdint>
#include <cstring>
#include <exception>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>

// Mirrored by `mod ffi` in lib.rs.
extern "C"
{
    struct luau_check_str
    {
        const char* data;
        size_t size;
    };

    struct luau_check_definitions
    {
        luau_check_str name;
        luau_check_str source;
    };

    struct luau_check_diagnostic
    {
        bool syntax;
        luau_check_str module;
        uint32_t line;
        uint32_t column;
        uint32_t end_line;
        uint32_t end_column;
        luau_check_str message;
    };

    // The lookups answer by calling `luau_check_answer` on `answer`, or not at all.
    struct luau_check_host
    {
        void* context;
        void (*resolve)(void* context, luau_check_str requirer, luau_check_str path, void* answer);
        void (*source)(void* context, luau_check_str module, void* answer);
        void (*diagnostic)(void* context, const luau_check_diagnostic* diagnostic);
        void (*failure)(void* context, int kind, luau_check_str detail);
    };
}

namespace
{

enum Failure
{
    kInternal = 0,
    kMissingModule = 1,
    kDefinitions = 2,
};

// Flags outside Analysis that checking needs: the parser's `f<<T>>()` syntax
// and the current type solver.
constexpr std::string_view kSharedFlags[] = {"LuauExplicitTypeInstantiationSyntax", "LuauSolverV2"};

constexpr std::string_view kAnalysisFlags[] = {
#include "analysis_flags.inc"
};

template<size_t N>
bool contains(const std::string_view (&names)[N], std::string_view name)
{
    for (std::string_view candidate : names)
        if (candidate == name)
            return true;
    return false;
}

bool isWanted(const char* name)
{
    if (contains(kSharedFlags, name))
        return true;
    return strncmp(name, "Luau", 4) == 0 && contains(kAnalysisFlags, name) && !Luau::isAnalysisFlagExperimental(name);
}

// Enables what luau-analyze enables, but only in Analysis: the flag list is
// shared with the VM and the compiler, whose behaviour must not change because
// a check ran. A static initializer cannot do this, because the flags register
// from other translation units in an unspecified order.
void enableFlags()
{
    static std::once_flag once;
    std::call_once(once, [] {
        for (Luau::FValue<bool>* flag = Luau::FValue<bool>::list; flag; flag = flag->next)
            if (!flag->value && isWanted(flag->name))
                flag->value = true;
    });
}

luau_check_str view(std::string_view text)
{
    return {text.data(), text.size()};
}

std::string own(luau_check_str text)
{
    return std::string(text.data, text.size);
}

struct StrictConfig : Luau::ConfigResolver
{
    Luau::Config config;

    StrictConfig()
    {
        config.mode = Luau::Mode::Strict;
    }

    const Luau::Config& getConfig(const Luau::ModuleName&, const Luau::TypeCheckLimits&) const override
    {
        return config;
    }
};

struct HostResolver : Luau::FileResolver
{
    const luau_check_host& host;
    std::unordered_map<Luau::ModuleName, std::optional<std::string>> sources;

    explicit HostResolver(const luau_check_host& host)
        : host(host)
    {
    }

    // Cached, because the frontend asserts when a source it has seen disappears.
    const std::optional<std::string>& source(const Luau::ModuleName& name)
    {
        auto [entry, inserted] = sources.try_emplace(name);
        if (inserted)
            host.source(host.context, view(name), &entry->second);
        return entry->second;
    }

    std::optional<Luau::SourceCode> readSource(const Luau::ModuleName& name) override
    {
        if (const std::optional<std::string>& text = source(name))
            return Luau::SourceCode{*text, Luau::SourceCode::Module};
        return std::nullopt;
    }

    std::optional<Luau::ModuleInfo> resolveModule(const Luau::ModuleInfo* requirer, Luau::AstExpr* node, const Luau::TypeCheckLimits&) override
    {
        const auto* path = node->as<Luau::AstExprConstantString>();
        if (!path || !requirer)
            return std::nullopt;

        std::optional<std::string> resolved;
        host.resolve(host.context, view(requirer->name), {path->value.data, path->value.size}, &resolved);
        if (!resolved)
            return std::nullopt;
        return Luau::ModuleInfo{*resolved};
    }
};

struct Checker
{
    const luau_check_host& host;
    StrictConfig config;
    HostResolver files;
    Luau::Frontend frontend;

    explicit Checker(const luau_check_host& host)
        : host(host)
        , files(host)
        , frontend(&files, &config)
    {
        Luau::registerBuiltinGlobals(frontend, frontend.globals);
    }

    void report(bool syntax, const std::string& module, const Luau::Location& location, const std::string& message)
    {
        const luau_check_diagnostic diagnostic{
            syntax,
            view(module),
            location.begin.line + 1,
            location.begin.column + 1,
            location.end.line + 1,
            location.end.column + 1,
            view(message),
        };
        host.diagnostic(host.context, &diagnostic);
    }

    void report(const std::string& module, const Luau::TypeError& error)
    {
        if (const auto* syntax = Luau::get<Luau::SyntaxError>(error))
            report(true, module, error.location, syntax->message);
        else
            report(false, module, error.location, Luau::toString(error, Luau::TypeErrorToStringOptions{&files}));
    }

    bool load(const std::string& name, const std::string& source)
    {
        const Luau::LoadDefinitionFileResult loaded =
            frontend.loadDefinitionFile(frontend.globals, frontend.globals.globalScope, source, name, false);
        if (loaded.success)
            return true;

        for (const Luau::ParseError& error : loaded.parseResult.errors)
            report(true, name, error.getLocation(), error.getMessage());
        if (loaded.module)
            for (const Luau::TypeError& error : loaded.module->errors)
                report(name, error);
        return false;
    }

    // An internal compiler error becomes a diagnostic on the root that raised
    // it, so the other roots are still checked.
    void check(const std::string& root)
    {
        try
        {
            frontend.check(root);
        }
        catch (const Luau::InternalCompilerError& error)
        {
            report(false, error.moduleName.value_or(root), error.location.value_or(Luau::Location()), error.what());
        }
    }

    // Reads each module once, however many roots require it.
    void reportModules()
    {
        std::set<Luau::ModuleName> modules;
        for (const auto& [name, node] : frontend.sourceNodes)
            modules.insert(name);
        for (const Luau::ModuleName& name : modules)
            if (const std::optional<Luau::CheckResult> result = frontend.getCheckResult(name, false))
                for (const Luau::TypeError& error : result->errors)
                    report(name, error);
    }
};

void run(const luau_check_host& host, const luau_check_str* roots, size_t rootCount, const luau_check_definitions* definitions, size_t definitionCount)
{
    enableFlags();
    Checker checker(host);

    for (size_t index = 0; index < definitionCount; ++index)
        if (!checker.load(own(definitions[index].name), own(definitions[index].source)))
            return host.failure(host.context, kDefinitions, definitions[index].name);
    Luau::freeze(checker.frontend.globals.globalTypes);

    // The frontend asserts on a root it cannot read.
    for (size_t index = 0; index < rootCount; ++index)
        if (!checker.files.source(own(roots[index])))
            return host.failure(host.context, kMissingModule, roots[index]);

    for (size_t index = 0; index < rootCount; ++index)
        checker.check(own(roots[index]));
    checker.reportModules();
}

} // namespace

extern "C" void luau_check_answer(void* answer, luau_check_str text)
{
    static_cast<std::optional<std::string>*>(answer)->emplace(text.data, text.size);
}

extern "C" void luau_check_run(
    const luau_check_host* host,
    const luau_check_str* roots,
    size_t rootCount,
    const luau_check_definitions* definitions,
    size_t definitionCount
) noexcept
{
    try
    {
        run(*host, roots, rootCount, definitions, definitionCount);
    }
    catch (const std::exception& error)
    {
        host->failure(host->context, kInternal, view(error.what()));
    }
}
