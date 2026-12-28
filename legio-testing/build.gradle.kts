plugins { `java-library` }

// Helpers shared by the tests of the other modules (TestPorts), on their test class path only. It
// depends on nothing, not even legio-core: a module whose tests use it would otherwise find the
// core jar next to its own classes.

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
