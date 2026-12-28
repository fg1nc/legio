package io.fginc.legio.stress;

/** CPU (percent of one processor) and memory of one server at one instant of the run. */
record Sample(long second, String node, double cpuPercent, long memoryBytes) {}
