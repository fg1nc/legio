/** The files of a dataset in a directory, shared by Legio's own file connectors; not an API for applications. */
@SuppressWarnings("module")
module io.fginc.legio.dataset.files {
    exports io.fginc.legio.dataset.files to
            io.fginc.legio.dataset.csv,
            io.fginc.legio.dataset.parquet;
}
