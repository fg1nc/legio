[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](windows.fr.md)

<!-- Keep in sync with windows.fr.md. -->

# Legio on Windows

**Until version 1.0, Windows is supported for development, not for production.** Use it to write, test and
try an application. Run a production cluster on Linux.

## What works

- **A cluster on one or more machines**, with the HTTP API and the console. The x64 packages include Java.
  [The first cluster without Docker](../guides/getting-started.md#without-docker) shows how to start one.
- **The build and the development commands**, described in
  [Contributing](../../CONTRIBUTING.md#on-windows).

A selection of the tests runs on Windows Server 2025: network, storage, paths, TLS certificates, extensions of the
server and development commands. Two servers and a console from the packages also form a cluster there. The full
suite runs on Linux.

## What is not guaranteed

| Topic | On Windows | What to do |
| --- | --- | --- |
| Private files | The stored data, the backups, the identity of a node and the trust files take the access rules of their parent folder. On Linux, only the account of the server can read them. | Put them in a folder that only this account can open. |
| Power failure | Java can force the content of a file to the disk, but not its name in the folder. A file just created or renamed can be missing after a power cut, and a confirmed write with it, even with `LEGIO_PERSISTENCE_SYNC=always` or `LEGIO_FILES_SYNC=true`. | Keep a copy on another machine. |
| New certificates | Renaming the new file over the old one works, and the member reloads it. Windows can refuse the renaming while another program has the file open. A link to a folder, as Kubernetes uses for a Secret, cannot be replaced in one step. | Use ordinary files and try again after a refusal. The member keeps its certificate in the meantime. |
| Stop | Only Ctrl-C in the window of the server, or a [maintenance stop](../guides/maintenance.md), lets it hand its data over and close its extensions. Closing the window leaves a few seconds at most. The Task Manager, `taskkill /F` and `Process.destroy()` in Java leave none. | Stop with Ctrl-C. After any other stop, expect the same effects as a crash. |
| Service | Legio does not install itself as a Windows service. | Start it in a window. |

## Run the tests

`.\gradlew.bat build` skips the tests that do not apply to Windows and gives the reason in the report. A few tests create
symbolic links: turn on the Developer Mode of Windows, or run them as an administrator.
