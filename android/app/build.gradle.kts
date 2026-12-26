plugins {
    alias(libs.plugins.android.application)
    alias(libs.plugins.kotlin.android)
    alias(libs.plugins.kotlin.compose)
}

// Among the other build output of the workspace.
val outside = rootProject.layout.projectDirectory.dir("../target/android")
layout.buildDirectory = outside.dir("app")

android {
    namespace = "pm.l4.ukai"
    compileSdk = 35
    buildToolsVersion = "35.0.0"

    defaultConfig {
        applicationId = "pm.l4.ukai"
        minSdk = 28
        targetSdk = 35
        versionCode = 3
        versionName = "0.3.0"
    }

    splits.abi {
        isEnable = true
        reset()
        include("arm64-v8a", "x86_64")
    }

    buildFeatures.compose = true

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions.jvmTarget = "17"

    // What build.sh makes of ukai-phone.
    sourceSets["main"].kotlin.srcDir(outside.dir("generated"))
    sourceSets["main"].jniLibs.srcDir(outside.dir("jniLibs"))
}

dependencies {
    implementation(libs.androidx.core)
    implementation(libs.androidx.lifecycle.compose)
    implementation(libs.androidx.lifecycle.viewmodel)
    implementation(libs.androidx.activity.compose)
    implementation(platform(libs.compose.bom))
    implementation(libs.compose.ui)
    implementation(libs.compose.material3)
    implementation(libs.camera.camera2)
    implementation(libs.camera.lifecycle)
    implementation(libs.camera.view)
    implementation(libs.zxing.core)
    implementation(libs.jna) { artifact { type = "aar" } }
    testImplementation(libs.junit)
    testImplementation(libs.coroutines.test)
}
