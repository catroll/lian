# -*- coding: utf-8 -*-

import os

from setuptools import find_packages, setup

here = os.path.dirname(os.path.abspath(__file__))
os.chdir(here)

version = '0.0.4'

with open('requirements.txt') as _file:
    requires = [i.strip() for i in _file]

with open('README.rst') as file:
    long_description = file.read()

setup(
    name='lian',
    version=version,
    packages=find_packages(where='src', exclude=['tests', 'tests.*']),
    package_dir={'': 'src'},
    license='http://www.apache.org/licenses/LICENSE-2.0',
    license_files=['NOTICE', 'THIRD_PARTY_NOTICES.md'],
    author='Hu Ang',
    author_email='ninedoors@126.com',
    url='https://gitee.com/catroll/lian/',
    description='lian is a python toolkit',
    long_description=long_description,
    long_description_content_type='text/x-rst',
    install_requires=requires,
    python_requires='>=2.7, !=3.0.*, !=3.1.*, !=3.2.*, !=3.3.*',
    classifiers=[
        'License :: OSI Approved :: Apache Software License',
        'Programming Language :: Python :: 2',
        'Programming Language :: Python :: 2.7',
        'Programming Language :: Python :: 3',
        'Programming Language :: Python :: 3.4',
        'Programming Language :: Python :: 3.5',
        'Programming Language :: Python :: 3.6',
        'Programming Language :: Python :: Implementation :: CPython',
        'Programming Language :: Python :: Implementation :: PyPy',
    ],
)
