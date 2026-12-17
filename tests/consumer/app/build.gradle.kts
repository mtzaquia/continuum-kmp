plugins { id("com.android.application") }

android {
    namespace = "sample.app"
    compileSdk = 37
    defaultConfig { minSdk = 23 }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
}

dependencies {
    implementation(project(":network"))
    implementation("io.github.mtzaquia:continuum:${property("continuumVersion")}")
}
