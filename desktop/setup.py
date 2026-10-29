from setuptools import setup, find_packages

setup(
    name="batchdaddy-cli",
    version="0.1.0",
    packages=find_packages(),
    install_requires=[
        "click>=8.0",
        "grpcio>=1.62",
        "grpcio-tools>=1.62",
        "protobuf>=4.25",
    ],
    entry_points={
        "console_scripts": [
            "bdcli=bdcli.main:cli",
        ],
    },
)
