plugins {
    `java-library`
    application
    `maven-publish`
    signing
}

group = "dev.schedar"
version = "0.3.1"

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
    withSourcesJar()
    withJavadocJar()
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
    mainClass.set("dev.schedar.sdk.examples.ConformanceWorker")
}

tasks.register<JavaExec>("sdkUnitTest") {
    group = "verification"
    description = "Runs dependency-free SDK self-tests."
    dependsOn(tasks.testClasses)
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("dev.schedar.sdk.SdkSelfTest")
    jvmArgs("-ea")
}

tasks.named<Test>("test") {
    failOnNoDiscoveredTests = false
}

tasks.named("check") {
    dependsOn("sdkUnitTest")
}

tasks.withType<Javadoc>().configureEach {
    (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:none", "-quiet")
}

publishing {
    publications {
        create<MavenPublication>("mavenJava") {
            artifactId = "schedar-sdk"
            from(components["java"])

            pom {
                name.set("Schedar Java SDK")
                description.set("Lightweight Java worker SDK for executing Schedar SDK tasks over bidirectional gRPC.")
                url.set("https://schedar.dev")

                licenses {
                    license {
                        name.set("Apache License, Version 2.0")
                        url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                    }
                }

                developers {
                    developer {
                        id.set("ryan-yee")
                        name.set("Fangpeng Ye")
                        email.set("ryanbusiness221@gmail.com")
                    }
                }

                scm {
                    connection.set("scm:git:git://github.com/Ryan-yee/schedar.git")
                    developerConnection.set("scm:git:ssh://github.com/Ryan-yee/schedar.git")
                    url.set("https://github.com/Ryan-yee/schedar")
                }
            }
        }
    }

    repositories {
        maven {
            name = "staging"
            url = uri(layout.buildDirectory.dir("staging-deploy"))
        }
    }
}

signing {
    val signingKey = System.getenv("GPG_PRIVATE_KEY")
    val signingPassword = System.getenv("GPG_PASSPHRASE")
    isRequired = !signingKey.isNullOrBlank()
    if (!signingKey.isNullOrBlank()) {
        useInMemoryPgpKeys(signingKey, signingPassword)
    }
    sign(publishing.publications["mavenJava"])
}
