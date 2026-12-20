#!/usr/bin/env python3
"""Print the GPU and the kernel driver currently bound to it."""

import platform
import re
import shutil
import subprocess


def run(cmd):
    try:
        return subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL)
    except (subprocess.CalledProcessError, FileNotFoundError):
        return ""


def apple_gpu():
    raw = run(["ioreg", "-r", "-d", "1", "-c", "AGXAccelerator"])
    if not raw:
        return None
    keys = {
        "model": r'"model" = "([^"]+)"',
        "kernel": r'"CFBundleIdentifierKernel" = "([^"]+)"',
        "io_class": r'"IOClass" = "([^"]+)"',
        "metal_plugin": r'"MetalPluginName" = "([^"]+)"',
        "driver_version": r'"IOSourceVersion" = "([^"]+)"',
        "matched": r'"IONameMatched" = "([^"]+)"',
        "cores": r'"gpu-core-count" = (\d+)',
    }
    info = {name: (re.search(pat, raw).group(1) if re.search(pat, raw) else "") for name, pat in keys.items()}
    if not info["kernel"]:
        return None
    return info


def nvidia_gpu():
    smi = shutil.which("nvidia-smi")
    if not smi:
        return None
    query = run(
        [
            smi,
            "--query-gpu=name,driver_version",
            "--format=csv,noheader",
        ]
    ).strip()
    if not query:
        return None
    name, driver = [part.strip() for part in query.split(",", 1)]
    module = run(["modinfo", "-F", "version", "nvidia"]).strip()
    return {"model": name, "kernel": "nvidia", "driver_version": driver, "module_version": module}


def main():
    print(f"os: {platform.system()} {platform.release()} {platform.machine()}")
    gpu = apple_gpu() or nvidia_gpu()
    if not gpu:
        print("gpu kernel: not found")
        return
    print(f"gpu: {gpu.get('model', '')}")
    print(f"kernel: {gpu['kernel']}")
    if gpu.get("io_class"):
        print(f"io class: {gpu['io_class']}")
    if gpu.get("metal_plugin"):
        print(f"metal plugin: {gpu['metal_plugin']}")
    if gpu.get("matched"):
        print(f"device match: {gpu['matched']}")
    if gpu.get("cores"):
        print(f"cores: {gpu['cores']}")
    if gpu.get("driver_version"):
        print(f"driver version: {gpu['driver_version']}")
    if gpu.get("module_version"):
        print(f"module version: {gpu['module_version']}")


if __name__ == "__main__":
    main()
