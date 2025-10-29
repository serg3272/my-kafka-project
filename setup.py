from setuptools import setup, find_packages

setup(
    name="my-kafka-app",
    version="0.1.0",
    packages=find_packages(),
    install_requires=[
        "confluent-kafka==2.3.0",
    ],
)
