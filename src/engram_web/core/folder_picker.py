"""Native directory selection in a separate process, never on the server thread."""
import os
import subprocess
import sys
from pathlib import Path
from threading import Lock

picker_lock = Lock()


def choose_directory(initial: Path, *, title="选择记忆根目录"):
    if not picker_lock.acquire(blocking=False):
        raise ValueError("文件夹选择窗口已打开")
    try:
        env = dict(os.environ, ENGRAM_FOLDER_INITIAL=str(initial), ENGRAM_FOLDER_TITLE=title)
        if os.name == "nt":
            script = """
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
Add-Type -AssemblyName System.Windows.Forms
$picker = New-Object System.Windows.Forms.FolderBrowserDialog
$picker.Description = $env:ENGRAM_FOLDER_TITLE
$picker.SelectedPath = $env:ENGRAM_FOLDER_INITIAL
$picker.ShowNewFolderButton = $true
$owner = New-Object System.Windows.Forms.Form
$owner.TopMost = $true
try {
    if ($picker.ShowDialog($owner) -eq [System.Windows.Forms.DialogResult]::OK) {
        [Console]::Write($picker.SelectedPath)
    }
} finally { $picker.Dispose(); $owner.Dispose() }
"""
            # Encode the fixed script; never interpolate a user path into code.
            import base64
            encoded = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
            command = ["powershell.exe", "-NoProfile", "-STA", "-EncodedCommand", encoded]
        else:
            command = [sys.executable, "-c", "import os,tkinter as t; from tkinter import filedialog; r=t.Tk(); r.withdraw(); print(filedialog.askdirectory(title=os.environ['ENGRAM_FOLDER_TITLE'], initialdir=os.environ['ENGRAM_FOLDER_INITIAL'], mustexist=True)); r.destroy()"]
        result = subprocess.run(command, env=env, capture_output=True, encoding="utf-8",
                                timeout=300, check=False,  # returncode handled below
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        if result.returncode:
            raise ValueError("无法打开系统文件夹选择器，可以手动输入路径")
        value = result.stdout.strip()
        if not value:
            return None
        path = Path(value)
        if not path.is_absolute() or not path.is_dir():
            raise ValueError("所选文件夹不可用")
        return str(path.resolve())
    except (OSError, subprocess.TimeoutExpired):
        raise ValueError("文件夹选择器不可用或已超时，可以重试或手动输入路径") from None
    finally:
        picker_lock.release()


def export_directory(initial: Path, *, title: str):
    if os.name == "nt":
        return choose_directory(initial, title=title)
    target = Path.home() / ".config" / "engram" / "exports"
    target.mkdir(mode=0o700, parents=True, exist_ok=True)
    if target.is_symlink() or target.stat().st_mode & 0o077 or target.stat().st_uid != os.getuid():
        raise ValueError("导出目录须归当前用户所有，权限设为 0700")
    return target
