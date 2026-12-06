ENSEMBL PRODUCTION INFRASTRUCTURE CORE PACKAGE 
 =============================================
[![CI](https://github.com/Ensembl/ensembl-prodinf-core/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Ensembl/ensembl-prodinf-core/actions/workflows/ci.yml)
![Coverage Status](https://coveralls.io/repos/github/Ensembl/ensembl-prodinf-core/badge.svg?branch=main)

Contain shared libraries used across other production team manages python packages

## Installation

From this checkout, run `python -m pip install .`. To include the MySQL driver used by
`mysql://` connections, run `python -m pip install '.[mysql]'`.

## Tests

Install the test dependencies with `python -m pip install '.[test]'`, then run
`python -m coverage run -m pytest`.
