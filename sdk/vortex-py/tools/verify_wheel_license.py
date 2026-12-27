"""Verify the MIT license shipped inside an SDK distribution wheel."""
from email.parser import BytesParser
from pathlib import Path
import sys
from zipfile import ZipFile


def verify(wheel: Path, source_license: Path) -> None:
    with ZipFile(wheel) as archive:
        names = archive.namelist()
        metadata_files = [name for name in names if name.endswith(".dist-info/METADATA")]
        if len(metadata_files) != 1:
            raise ValueError("Expected one wheel METADATA file")
        metadata_path = metadata_files[0]
        license_path = metadata_path.replace("/METADATA", "/licenses/LICENSE")
        if names.count(license_path) != 1:
            raise ValueError("Wheel does not contain exactly one SDK license file")
        metadata = BytesParser().parsebytes(archive.read(metadata_path))
        if metadata.get("License-Expression") != "MIT" or "LICENSE" not in metadata.get_all("License-File", []):
            raise ValueError("Wheel metadata does not declare the bundled MIT license")
        if archive.read(license_path) != source_license.read_bytes():
            raise ValueError("Wheel license does not match the SDK license")


if __name__ == "__main__":
    if len(sys.argv) == 2 and sys.argv[1] in ("-h", "--help"):
        print("Usage: verify_wheel_license.py WHEEL")
        raise SystemExit(0)
    if len(sys.argv) != 2 or sys.argv[1].startswith("-"):
        raise SystemExit("Usage: verify_wheel_license.py WHEEL")
    verify(Path(sys.argv[1]), Path(__file__).resolve().parents[1] / "LICENSE")
    print("Wheel contains the exact MIT license and declares it in METADATA")
