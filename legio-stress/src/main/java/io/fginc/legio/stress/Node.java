package io.fginc.legio.stress;

/** One {@code legio-server}: its machine (from 1), its number on the machine (from 1) and its API. */
record Node(int machine, int server, String url) {
    String name() {
        return "vm" + machine + "/" + server;
    }
}
