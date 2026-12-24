//! What only the Java side can give.

use std::{ffi::c_void, sync::Once};

use jni::{
    JNIEnv,
    objects::{JClass, JObject},
};

static INSTALLED: Once = Once::new();

/// `net.ln4.ukai.core.Native.installContext(context)`, with the application's context.
#[unsafe(no_mangle)]
pub extern "system" fn Java_net_ln4_ukai_core_Native_installContext(
    env: JNIEnv<'_>,
    _class: JClass<'_>,
    context: JObject<'_>,
) {
    INSTALLED.call_once(|| {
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
