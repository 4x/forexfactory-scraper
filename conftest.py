"""Keep standalone package tests isolated from operator dotenv files."""

from hawaiifx_environment import set_environment_file_loading

set_environment_file_loading(False)
