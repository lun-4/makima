package pm.l4.ukai

import net.ln4.ukai.core.Ask
import net.ln4.ukai.core.Copying
import net.ln4.ukai.core.Item
import net.ln4.ukai.core.Machine
import net.ln4.ukai.core.Model
import net.ln4.ukai.core.PermissionChoice
import net.ln4.ukai.core.Project
import net.ln4.ukai.core.ProjectCopy
import net.ln4.ukai.core.Question
import net.ln4.ukai.core.QuestionOption
import net.ln4.ukai.core.Queued
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadState
import net.ln4.ukai.core.ToolState

private const val MINUTE = 60_000L
private const val HOUR = 60 * MINUTE
private const val DAY = 24 * HOUR

object Sample {
    const val DESK = "desk"
    private const val LAPTOP = "laptop"
    private const val NAS = "nas"

    private fun ago(ms: Long) = (System.currentTimeMillis() - ms).toULong()

    val emptyWorld = World(
        listOf(machine(DESK, "desk", true), machine("phone", "Pixel 9", true, isClient = true, isThis = true)),
        emptyList(),
        emptyList(),
        null,
    )

    fun world() = World(
        listOf(
            machine(DESK, "desk", true),
            machine(LAPTOP, "laptop", true),
            machine(NAS, "nas", false),
            machine("phone", "Pixel 9", true, isClient = true, isThis = true),
            machine("tablet", "Firefox on the tablet", false, isClient = true),
        ),
        listOf(
            Project(
                "shop", "shop", DESK, "/home/luna/work/shop",
                listOf(ProjectCopy(LAPTOP, "/home/luna/ukai/shop", DESK, ago(3 * HOUR), true)), emptyList(), emptyList(),
            ),
            Project(
                "makima", "makima", DESK, "/home/luna/maki", emptyList(),
                listOf(Copying(LAPTOP, 412_000_000UL, 981_000_000UL)), emptyList(),
            ),
            Project(
                "notes", "field-notes", NAS, "/srv/notes",
                listOf(ProjectCopy(DESK, "/home/luna/ukai/field-notes", NAS, ago(6 * DAY), true)), emptyList(), listOf(DESK),
            ),
        ),
        listOf(
            thread("build", DESK, "shop", "Make the checkout survive a lost connection", 4 * MINUTE, ThreadState.WaitsForPermission),
            thread("schema", LAPTOP, "shop", "Plan the move of orders to the new schema", 38 * MINUTE, ThreadState.WaitsForAnswer),
            thread("docs", DESK, "makima", "Write the page about remote machines", 20_000, ThreadState.Working),
            thread("review", LAPTOP, "makima", "Review the retry logic of the provider host", 12 * MINUTE, ThreadState.Idle, jobs = 2UL),
            thread("copy", LAPTOP, "makima", "Find out why the splash flickers on resize", 15 * MINUTE, ThreadState.Copying(412UL, 981UL)),
            thread(
                "release", DESK, "makima", "Cut release 0.7.1", 2 * HOUR,
                ThreadState.Failed("openai/gpt-5.6-luna: the account has no credit left"),
            ),
            thread("calc", DESK, null, "What does the calculator test print?", 5 * HOUR, ThreadState.Resting),
            thread("tides", NAS, "notes", "Collect the tide tables of 2026 into one file", DAY + HOUR, ThreadState.Resting, online = false),
            thread("gone", DESK, "notes", "Sort the bird sightings by place", 3 * DAY, ThreadState.Resting, readOnly = true),
            thread("css", LAPTOP, "shop", "Align the price column in the basket on narrow screens", 9 * DAY, ThreadState.Resting),
        ),
        null,
    )

    private fun machine(id: String, name: String, isOnline: Boolean, isClient: Boolean = false, isThis: Boolean = false) =
        Machine(id, name, isOnline, isClient, id == DESK, isThis, null)

    private fun thread(
        id: String,
        machine: String,
        project: String?,
        title: String,
        age: Long,
        state: ThreadState,
        online: Boolean = true,
        readOnly: Boolean = false,
        jobs: ULong = 0UL,
    ) = Thread(id, machine, project, title, "/home/luna", ago(age), state, online, readOnly, jobs)

    val models = listOf(
        "anthropic/claude-opus-5-6", "anthropic/claude-sonnet-5", "openai/gpt-5.6-luna", "openai/gpt-5.6-mini",
        "gemini/gemini-3.5-pro", "gemini/gemini-3.5-flash", "ollama/glm-5.2", "ollama/qwen-4-coder", "openrouter/kimi-k3",
    ).map { Model(it, it.substringBefore('/')) }

    private fun call(id: String, name: String, header: String, ms: Long?, state: ToolState = ToolState.DONE, vararg lines: String) =
        Item.Tool(id, name, header, state, lines.toList(), ms?.toULong(), null, 0u, emptyList(), false)

    fun asks(id: String): List<Ask> = when (id) {
        "build" -> listOf(
            Ask.Permission(
                "p1", null, "bash",
                listOf(
                    "pnpm --filter checkout test -- --run offline.spec.ts",
                    "git add -A apps/checkout",
                    "git commit -m \"Keep the basket while the network is away\"",
                ),
                listOf(
                    PermissionChoice.AllowOnce, PermissionChoice.AllowSession, PermissionChoice.AllowProject,
                    PermissionChoice.AllowAlways, PermissionChoice.Deny,
                ),
            ),
        )
        "schema" -> listOf(
            Ask.Question(
                "q1", null,
                listOf(
                    Question(
                        "How should the 40 million old rows move? Both ways keep `orders` readable.", false,
                        listOf(
                            QuestionOption("In batches, at night", "About 3 nights. Nobody notices."),
                            QuestionOption("On first read", "Starts now, and never quite ends."),
                            QuestionOption("All at once", "20 minutes without a shop."),
                        ),
                    ),
                ),
            ),
        )
        "calc" -> listOf(
            Ask.Question(
                "q2", "the reviewer",
                listOf(
                    Question("Which **platforms** should it be tried on?", true, listOf("Linux", "macOS", "Windows").map { QuestionOption(it, null) }),
                    Question("What is the release called?", false, emptyList()),
                ),
            ),
        )
        else -> emptyList()
    }

    fun queued(id: String): List<Queued> = when (id) {
        "docs" -> listOf(
            Queued("message 1", "And add a diagram", 0u, "Goes in at the next step"),
            Queued("message 2", "Like in this picture", 1u, "Goes in at the next step"),
            Queued("message 3", "Then read the whole page again as somebody who has never heard of a relay, and shorten it", 0u, "Goes in after this turn"),
        )
        else -> emptyList()
    }

    fun items(id: String, title: String): List<Item> = when {
        id.startsWith("new") -> listOf(Item.User(title, 0u))
        id == "build" -> earlier() + listOf(
            Item.User("Good. Now write a test that cuts the network in the middle of a payment, and commit when it passes.", 0u),
            Item.Thinking("**Testing the cut**\nPlaywright can take the context offline. The payment has to be begun by then.", null),
            call("c1", "read", "apps/checkout/src/pay.ts", 40),
            call("c2", "write", "apps/checkout/tests/offline.spec.ts", 60),
            Item.Agent("The test is written. It takes the page offline right after `POST /pay` left, and expects the basket to be there once it is back.", null, 0u),
            call("run", "bash", "Run the offline test and commit", null, ToolState.RUNNING),
        )
        id == "docs" -> earlier() + Item.User("Write the page about remote machines. Keep it short.", 1u)
        id == "release" -> earlier() + listOf(
            Item.User("Cut release 0.7.1", 0u),
            call("c9", "bash", "just ci", 184_000, ToolState.FAILED, "error: test failed, to rerun pass `-p makima-ui`"),
        )
        else -> earlier()
    }

    private fun earlier() = listOf(
        Item.User("The checkout loses the basket when the train goes into a tunnel. Find out why, and fix it.", 0u),
        Item.Thinking("**Looking for where the basket lives**\nIt may be kept in memory only.", null),
        call("a1", "grep", "basket in apps/checkout/src", 120),
        call("a2", "read", "apps/checkout/src/basket.ts", 30),
        call("a3", "read", "apps/checkout/src/api/client.ts lines 40-122", 30),
        Item.Thinking("The store is cleared on any failed request.", null),
        call("a4", "bash", "Run the checkout tests", 8_400),
        call("a5", "edit", "apps/checkout/src/basket.ts", 50),
        call("a6", "bash", "Run the checkout tests again", 65_000, ToolState.FAILED, "FAIL tests/basket.spec.ts > keeps items"),
        call("a7", "edit", "apps/checkout/src/api/client.ts", 50),
        Item.Agent(ANSWER, null, 0u),
    )

    private val ANSWER = """
        The basket was thrown away on **every** failed request, not only on a real `410 Gone`.

        ## What changed

        - `client.ts` tells a lost connection from an answer of the server
        - `basket.ts` keeps its items until the server says they are gone

        ```ts
        if (error instanceof NetworkError) {
          return retry(request, { after: backoff(attempt), keep: basket.snapshot() });
        }
        ```

        | Case | Before | Now |
        |---|---|---|
        | Tunnel | basket empty | kept, sent again |
        | `410 Gone` | basket empty | basket empty |
        | `500` | basket empty | kept, message shown |

        All 214 tests pass. The [Playwright docs](https://playwright.dev/docs/network) show how to cut the network in a test, if you want one for this.
    """.trimIndent()

    const val THOUGHT = "**Checking what is there**\nThe harness already starts two daemons, so the page can point to one command. The relay needs only a sentence."

    val REPLY = """
        That works now. In short:

        1. The page begins with the one command that matters, `makima ukai invite`
        2. What happens on the network comes after it
        3. Everything about relays moved to its own page

        > A machine that is asleep stays in the list, and its threads can be read again once it wakes.

        ```sh
        makima ukai enroll ${'$'}(ssh laptop makima ukai enroll --print-ticket)
        makima ukai threads --machine laptop
        ```

        I kept the old anchors, so links from the **quick start** still work. Shall I also shorten the section about copies? It says the same thing three times.
    """.trimIndent()

    val output = """
        > checkout@4.2.0 test
        > vitest --run offline.spec.ts

         RUN  v3.1.2 /home/luna/work/shop/apps/checkout

         ✓ tests/offline.spec.ts (3 tests) 6120ms
           ✓ keeps the basket while the network is away 2911ms
           ✓ sends the payment once and only once 2204ms
           ✓ says so when it waits 1005ms

         Test Files  1 passed (1)
              Tests  3 passed (3)
           Duration  7.90s

        [main 4be1c2f] Keep the basket while the network is away
         3 files changed, 88 insertions(+), 12 deletions(-)
    """.trimIndent()

    fun body(call: String): String = if (call == "a1") (1..180).joinToString("\n") { "apps/checkout/src/basket.ts:$it: const basket = load(key)" } else output
}
