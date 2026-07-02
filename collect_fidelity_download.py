import os
import shutil
import time
from datetime import datetime


BASE_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(BASE_DIR, 'output')
DOWNLOADS_DIR = os.path.join(os.path.expanduser('~'), 'Downloads')

os.makedirs(OUTPUT_DIR, exist_ok=True)


def snapshot_downloads():
    files = {}
    if not os.path.exists(DOWNLOADS_DIR):
        return files

    for filename in os.listdir(DOWNLOADS_DIR):
        path = os.path.join(DOWNLOADS_DIR, filename)
        if os.path.isfile(path):
            try:
                files[path] = os.path.getmtime(path)
            except OSError:
                continue
    return files


def wait_for_new_file(before_snapshot, timeout_seconds=300):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        for filename in os.listdir(DOWNLOADS_DIR):
            if filename.lower().endswith('.crdownload'):
                continue
            path = os.path.join(DOWNLOADS_DIR, filename)
            if not os.path.isfile(path):
                continue
            try:
                modified_time = os.path.getmtime(path)
            except OSError:
                continue
            previous_modified_time = before_snapshot.get(path)
            if previous_modified_time is None or modified_time > previous_modified_time:
                return path
        time.sleep(2)
    raise TimeoutError(f'No new Fidelity export was detected in {DOWNLOADS_DIR}.')


def move_to_output(downloaded_path):
    extension = os.path.splitext(downloaded_path)[1] or '.csv'
    final_path = os.path.join(
        OUTPUT_DIR,
        f"Vivek-Fid-Activity-{datetime.now().strftime('%d%m%Y')}{extension}"
    )
    if os.path.exists(final_path):
        os.remove(final_path)
    shutil.move(downloaded_path, final_path)
    return final_path


def main():
    print(f'Watching {DOWNLOADS_DIR} for a new Fidelity download...')
    print('Use your normal Chrome window (already logged in to Fidelity), open Activity, and click Download CSV.')
    before_snapshot = snapshot_downloads()
    downloaded_path = wait_for_new_file(before_snapshot)
    final_path = move_to_output(downloaded_path)
    print(f'Fidelity activity file saved to {final_path}')


if __name__ == '__main__':
    main()
