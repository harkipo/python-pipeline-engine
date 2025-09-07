"""
Setup script for the Pipeline System
"""

from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

with open("requirements.txt", "r", encoding="utf-8") as fh:
    requirements = [line.strip() for line in fh if line.strip() and not line.startswith("#")]

setup(
    name="pipeline-system",
    version="1.0.0",
    author="Pipeline System Team",
    author_email="pipeline@example.com",
    description="A configurable pipeline system for executing Python, API, and LLM tasks",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/example/pipeline-system",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.8",
    install_requires=requirements,
    entry_points={
        "console_scripts": [
            "pipeline-system=main:main",
        ],
    },
    include_package_data=True,
    package_data={
        "pipeline_system": ["*.json", "*.yaml", "*.yml"],
    },
)
