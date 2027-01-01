# Phase 19: Windows folder-picker crash fix

## Observed failure

The previous picker created a Tkinter/Tcl interpreter inside the Flask request
worker thread. After the request returned, Tcl cleanup could happen from a
different thread. The user's log showed:

```text
Tcl_AsyncDelete: async handler deleted by the wrong thread
exit code -2147483645
```

The process could stay alive long enough to start migration, then terminate
while the destination generation was being deeply validated.

## Fix

Windows no longer imports or creates Tkinter. The picker uses the Win32 shell
dialog `SHBrowseForFolderW` through `ctypes`:

- the current foreground window is used as the owner;
- `kernel32.GetConsoleWindow` is the fallback owner lookup. `GetConsoleWindow`
  is not a `user32` export, so resolving it from `user32` would turn the picker
  request into a 503 before the dialog opens;
- writable `ctypes.create_unicode_buffer(...)` values are explicitly cast to
  `LPWSTR` before they enter `BROWSEINFO.pszDisplayName` or
  `SHGetPathFromIDListW`. Passing the array object directly is rejected by
  `ctypes` as `c_wchar_Array_N` versus `c_wchar_p`;
- the dialog is raised with `SetForegroundWindow` and `SetWindowPos`;
- COM is initialized on the request thread and failure is checked before the
  dialog opens;
- the returned PIDL is released with `CoTaskMemFree`;
- all pointer-bearing Win32 arguments have explicit ctypes types;
- picker calls are serialized so two browser tabs cannot open two native
  dialogs at once.

The picker only returns a path. It does not copy, delete, compress, index, or
switch the database. The existing validate, snapshot, verify, commit, and
restart flow remains unchanged.

## Verification

The regression suite checks that:

- the public picker seam returns the selected server path;
- the source no longer contains a Tk runtime path;
- the selected path still requires explicit validation;
- migration/import/delete/search tests remain green.

The Linux sandbox cannot open a real Windows dialog. The final acceptance step
must be run on Windows: click **Выбрать папку…**, confirm the dialog is above
Chrome and the server terminal, select a folder, validate it, and verify that
the server remains alive through migration.
