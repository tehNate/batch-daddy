from setuptools import setup, find_packages

setup(
    name="batchdaddy-cli",
    version="0.4.1",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=[],
    entry_points={
        "console_scripts": [
            "bdcli=bdcli.main:main",
        ],
    },
)
