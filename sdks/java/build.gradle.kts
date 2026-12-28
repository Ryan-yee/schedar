plugins {
    `java-library`
    application
}

group = "io.schedar"
version = "0.3.0"

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("io.grpc:grpc-netty:1.57.2")
    implementation("io.grpc:grpc-stub:1.57.2")
    api("com.google.protobuf:protobuf-java:3.24.4")
    api("com.google.code.gson:gson:2.10.1")
}

application {
    mainClass.set("io.schedar.sdk.examples.ConformanceWorker")
}

tasks.register<JavaExec>("sdkUnitTest") {
    group = "verification"
    description = "Runs dependency-free SDK self-tests."
    dependsOn(tasks.testClasses)
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("io.schedar.sdk.SdkSelfTest")
    jvmArgs("-ea")
}

tasks.named<Test>("test") {
    failOnNoDiscoveredTests = false
}

tasks.named("check") {
    dependsOn("sdkUnitTest")
}
