//! What only the Java side can give.

use std::{
    ffi::{CStr, CString, c_char, c_int, c_void},
    io::{self, Write},
    sync::Once,
};

use jni::{
    JNIEnv,
    objects::{JClass, JObject},
};

const TAG: &CStr = c"ukai";
/// `ANDROID_LOG_INFO`. The line itself has the level.
const PRIORITY: c_int = 4;
/// Nothing of other crates, which may name keys or addresses.
const LOGGED: &str = "ukai_phone=info";

static INSTALLED: Once = Once::new();

#[link(name = "log")]
unsafe extern "C" {
    fn __android_log_write(priority: c_int, tag: *const c_char, text: *const c_char) -> c_int;
}

/// Each write is one event.
struct Logcat;

impl Write for Logcat {
    fn write(&mut self, event: &[u8]) -> io::Result<usize> {
        let text = CString::new(event.trim_ascii_end())?;
        // SAFETY: both are C strings that outlive the call.
        unsafe { __android_log_write(PRIORITY, TAG.as_ptr(), text.as_ptr()) };
        Ok(event.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn log_to_logcat() {
    let logs = tracing_subscriber::fmt()
        .with_env_filter(LOGGED)
        .with_ansi(false)
        .without_time()
        .with_writer(|| Logcat);
    let _ = logs.try_init();
}

/// `net.ln4.ukai.core.Native.installContext(context)`, with the application's context.
#[unsafe(no_mangle)]
pub extern "system" fn Java_net_ln4_ukai_core_Native_installContext(
    env: JNIEnv<'_>,
    _class: JClass<'_>,
    context: JObject<'_>,
) {
    INSTALLED.call_once(|| {
        log_to_logcat();
        let (Ok(vm), Ok(context)) = (env.get_java_vm(), env.new_global_ref(context)) else {
            return;
        };
        let pointer = context.as_obj().as_raw();
        // It has to stay valid until the process ends.
        std::mem::forget(context);
        // SAFETY: the VM lives as long as the process, and the global reference is never released.
        unsafe {
            ukai_net::install_android_context(
                vm.get_java_vm_pointer().cast::<c_void>(),
                pointer.cast::<c_void>(),
            );
        }
    });
}
