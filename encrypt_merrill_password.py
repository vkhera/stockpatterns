from cryptography.fernet import Fernet
import getpass
import json
import os


ML_CONFIG_PATH = os.path.join(os.path.dirname(__file__), 'ml.json')


def load_existing_key():
    if not os.path.exists(ML_CONFIG_PATH):
        return None
    try:
        with open(ML_CONFIG_PATH, 'r', encoding='utf-8') as file_handle:
            config = json.load(file_handle)
        key = config.get('key')
        return key.encode() if key else None
    except Exception:
        return None


def main():
    user_id = input('Enter your Merrill user id: ').strip()
    if not user_id:
        raise ValueError('Merrill user id is required.')

    password = getpass.getpass('Enter your Merrill password: ')
    if not password:
        raise ValueError('Merrill password is required.')

    key = load_existing_key() or Fernet.generate_key()
    fernet = Fernet(key)
    encrypted_password = fernet.encrypt(password.encode()).decode()

    config = {
        'user_id': user_id,
        'password': encrypted_password,
        'key': key.decode(),
        'login_url': 'https://olui2.fs.ml.com/login/signin.aspx',
        'activity_url': 'https://olui2.fs.ml.com/TFPActivity/Activity.aspx'
    }

    with open(ML_CONFIG_PATH, 'w', encoding='utf-8') as file_handle:
        json.dump(config, file_handle, indent=2)

    print(f'Merrill credentials encrypted and saved to {ML_CONFIG_PATH}.')


if __name__ == '__main__':
    main()