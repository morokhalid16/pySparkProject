from setuptools import setup, find_packages

setup(
    name='pyspark-learning-lab',
    version='0.1',
    author='Your Name',
    author_email='your.email@example.com',
    description='A hands-on lab project for learning PySpark',
    packages=find_packages(where='src'),
    package_dir={'': 'src'},
    install_requires=[
        'pyspark>=3.0.0',
        'pandas>=1.0.0'
    ],
    python_requires='>=3.6',
)