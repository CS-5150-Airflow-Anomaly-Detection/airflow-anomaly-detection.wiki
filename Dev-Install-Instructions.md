I have added some notes about the installation process, below.  My laptop is on Windows 11.

# 1. Download Windows Subsystem for Linux
Distribution Ubuntu 22.04.  Now within the Ubuntu shell, running the command `lsb_release -a` should give:
```
No LSB modules are available.
Distributor ID: Ubuntu
Description:    Ubuntu 22.04.5 LTS
Release:        22.04
Codename:       jammy
```

# 2. Install Dependencies
Ran the following to install dependencies:

```
sudo apt update
sudo apt upgrade -y

sudo apt install -y \
  build-essential \
  gcc \
  g++ \
  make \
  pkg-config

sudo apt install -y \
  python3 \
  python3-venv \
  python3-dev \
  python3-pip

	
sudo apt install -y \
  libpq-dev \
  default-libmysqlclient-dev \
  sqlite3

sudo apt install -y \
  libssl-dev \
  libffi-dev \
  zlib1g-dev \
  libbz2-dev \
  liblzma-dev \
  libreadline-dev

sudo apt install -y git

sudo apt install -y \
  libkrb5-dev \
  krb5-config \
  gcc \
  python3-dev

```
	
Then I installed uv:

```
curl -LsSf https://astral.sh/uv/install.sh | sh

```
(then had to restart the wsl shell)
	
Installed prek:

```
uv tool install prek
prek install -f
prek install -f --hook-type pre-push
```
	
Installed Docker Desktop on Windows
Then made sure WSL integration worked following directions here: [WSL | Docker Docs](https://docs.docker.com/desktop/features/wsl/)

Followed the instructions [here](https://github.com/apache/airflow/blob/main/contributing-docs/03a_contributors_quick_start_beginners.rst#option-a--breeze-on-your-laptop)


You can then go to http://localhost:28080/ with username admin and password admin to see the UI.