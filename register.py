#!/usr/bin/env python3
"""Signal Registration Script for ReplyFast

This script guides you through linking ReplyFast as a secondary device
to your existing Signal account.

Pass --re-register to discard an existing registration and link again, which
is what you want after the device has been unlinked from your phone (the
symptom is a "403 Forbidden" when receiving messages).
"""

import argparse
import shutil
import sys
import time
from pathlib import Path

from replyfast import SignalClient

DATA_DIR = "./data"


def parse_args():
    parser = argparse.ArgumentParser(
        description="Link ReplyFast as a secondary device to your Signal account."
    )
    parser.add_argument(
        "--re-register",
        action="store_true",
        help="discard the existing registration and link again",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="skip the confirmation prompt for --re-register",
    )
    parser.add_argument(
        "--data-dir",
        default=DATA_DIR,
        help=f"Signal data directory (default: {DATA_DIR})",
    )
    return parser.parse_args()


def backup_store(data_dir):
    """Move an existing store aside, returning the backup directory.

    The store is renamed rather than deleted: linking mints fresh credentials,
    so the old database is dead weight, but it still holds the synced contact
    and group cache that is tedious to lose by accident.
    """
    data_path = Path(data_dir)
    store_files = sorted(data_path.glob("signal.db*"))
    if not store_files:
        return None

    backup_path = data_path / f"backup-{time.strftime('%Y%m%d-%H%M%S')}"
    backup_path.mkdir(parents=True)
    for path in store_files:
        shutil.move(str(path), str(backup_path / path.name))
    return backup_path


def main():
    args = parse_args()

    print("=== ReplyFast Signal Registration ===\n")

    client = SignalClient(args.data_dir)
    registered = client.is_registered_sync()

    if registered and not args.re_register:
        print("Already registered!")
        info = client.whoami_sync()
        print(f"Phone: {info.phone_number}")
        print(f"UUID: {info.uuid}")
        print(f"Device ID: {info.device_id}")
        print("\nPass --re-register to link this device again.")
        return

    if args.re_register:
        if registered:
            info = client.whoami_sync()
            print("Currently registered as:")
            print(f"Phone: {info.phone_number}")
            print(f"UUID: {info.uuid}")
            print(f"Device ID: {info.device_id}")
        else:
            print("No usable registration found in", args.data_dir)

        print(
            "\nRe-registering moves the existing store aside and links a new device."
        )
        print(
            "Remove the old device first: Signal app -> Settings -> Linked Devices."
        )

        if not args.yes:
            answer = input("\nContinue? [y/N]: ").strip().lower()
            if answer not in ("y", "yes"):
                print("Aborted.")
                return

        # SignalClient holds the SQLite database open, so drop it before the
        # files move out from under it.
        del client

        backup_path = backup_store(args.data_dir)
        if backup_path:
            print(f"\nPrevious store moved to: {backup_path}")

        client = SignalClient(args.data_dir)

    link_device(client)


def link_device(client):
    print("\n--- Secondary Device Linking ---")
    print("\nThis will link ReplyFast as a secondary device to your Signal account.")
    print("You will need your phone with Signal installed.\n")

    device_name = input("Device name (default: ReplyFast): ").strip() or "ReplyFast"

    print("\nGenerating linking URL...")
    print("Open Signal app -> Settings -> Linked Devices -> Link New Device")
    print()

    def on_url(url):
        print(f"\nProvisioning URL: {url}")
        print()

        # Generate ASCII QR code if qrcode is available
        try:
            import qrcode

            qr = qrcode.QRCode()
            qr.add_data(url)
            qr.make()
            qr.print_ascii(invert=True)
        except ImportError:
            print("(Install 'qrcode' package for QR code display: pip install qrcode)")

        print("\nWaiting for you to scan the QR code with Signal...")

    try:
        client.link_device_sync(device_name, on_url)
        print("\nDevice linked successfully!")
        print("You can now use ReplyFast to send and receive messages.")
    except Exception as e:
        print(f"\nLinking failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
