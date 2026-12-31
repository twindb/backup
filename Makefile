.PHONY: clean clean-test clean-pyc clean-build docs help
.DEFAULT_GOAL := help
define BROWSER_PYSCRIPT
import os, webbrowser, sys
try:
	from urllib import pathname2url
except:
	from urllib.request import pathname2url

webbrowser.open("file://" + pathname2url(os.path.abspath(sys.argv[1])))
endef
export BROWSER_PYSCRIPT

define PRINT_HELP_PYSCRIPT
import re, sys

for line in sys.stdin:
	match = re.match(r'^([a-zA-Z0-9_-]+):.*?## (.*)$$', line)
	if match:
		target, help = match.groups()
		print("%-40s %s" % (target, help))
endef
export PRINT_HELP_PYSCRIPT
UV := uv
# --locked uses uv.lock as committed. If pyproject.toml has changed since
# uv.lock was written, the command fails instead of updating the lock.
UV_RUN := $(UV) run --locked
BROWSER := $(UV_RUN) python -c "$$BROWSER_PYSCRIPT"

pwd := $(shell pwd)
LOG_LEVEL := info

help:
	@$(UV) run --no-project python -c "$$PRINT_HELP_PYSCRIPT" < $(MAKEFILE_LIST)

.PHONY: lock
lock: ## Update uv.lock after editing dependencies in pyproject.toml
	$(UV) lock

.PHONY: upgrade-requirements
upgrade-requirements: ## Upgrade every locked dependency within its range in pyproject.toml
	$(UV) lock --upgrade

.PHONY: bootstrap
bootstrap: ## Create .venv from uv.lock, with the dev and docs groups
	$(UV) sync --locked

clean: clean-build clean-pyc clean-test clean-docs ## remove all build, test, coverage and Python artifacts

clean-build: ## remove build artifacts
	rm -fr build/
	rm -fr dist/
	rm -fr .eggs/
	rm -rf pkg/
	rm -rf cache/
	find . -path ./.venv -prune -o -name '*.egg-info' -exec rm -fr {} +
	find . -path ./.venv -prune -o -name '*.egg' -exec rm -f {} +

clean-pyc: ## remove Python file artifacts
	find . -path ./.venv -prune -o -name '*.pyc' -exec rm -f {} +
	find . -path ./.venv -prune -o -name '*.pyo' -exec rm -f {} +
	find . -path ./.venv -prune -o -name '*~' -exec rm -f {} +
	find . -path ./.venv -prune -o -name '__pycache__' -exec rm -fr {} +

clean-test: ## remove test and coverage artifacts
	rm -fr .tox/
	rm -f .coverage coverage.xml
	rm -fr htmlcov/
	rm -rf .pytest_cache


clean-docs:
	rm -rf docs/_build

.PHONY: black
black: ## Fix code style errors
	$(UV_RUN) black twindb_backup tests packaging

.PHONY: isort
isort: ## Fix import order errors
	$(UV_RUN) isort twindb_backup tests packaging

lint: ## check style with pylint
	$(UV_RUN) yamllint --no-warnings -f parsable .
	$(UV_RUN) isort --check-only twindb_backup tests packaging
	$(UV_RUN) black --diff --check twindb_backup tests packaging
	$(UV_RUN) pycodestyle twindb_backup packaging
	$(UV_RUN) pylint twindb_backup packaging/smoke_test.py packaging/s3_test.py


test: ## Run tests quickly with the default Python and generate code coverage report
	$(UV_RUN) pytest -xv --cov-report term-missing --cov-report xml --cov=./twindb_backup tests/unit

test-integration: ## Run integration tests. They need Docker, an image in DOCKER_IMAGE and AWS credentials
	$(UV_RUN) pytest -xsv tests/integration/

# The .deb is for Ubuntu noble on amd64 only. The platform is explicit, so an arm64 host builds and tests it too.
PACKAGE_PLATFORM := linux/amd64
PACKAGER_IMAGE := twindb-backup-packager

.PHONY: package
package: ## Build the .deb for Ubuntu noble into dist/, in a container (see packaging/README.rst)
	mkdir -p dist
	docker build --pull --platform $(PACKAGE_PLATFORM) -t $(PACKAGER_IMAGE) packaging
	docker run --rm --platform $(PACKAGE_PLATFORM) -e PACKAGE_VERSION_SUFFIX \
		-v "$(CURDIR)":/src:ro -v "$(CURDIR)/dist":/dist $(PACKAGER_IMAGE)

# The tests install packages and write /etc, so they run in a clean container that is removed afterwards.
PACKAGE_TEST := docker run --rm --pull always --platform $(PACKAGE_PLATFORM) -v "$(CURDIR)":/src:ro ubuntu:noble bash

.PHONY: package-smoke-test
package-smoke-test: ## Install the .deb from dist/ on a clean Ubuntu noble and test it
	$(PACKAGE_TEST) /src/packaging/smoke-test.sh

.PHONY: package-upgrade-test
package-upgrade-test: ## Upgrade 3.3.0 to the .deb from dist/ on a clean Ubuntu noble, then remove and purge it
	$(PACKAGE_TEST) /src/packaging/upgrade-test.sh

S3_TEST_IMAGE := twindb-backup-s3-test

.PHONY: package-s3-test
package-s3-test: ## Back up to a stand-in for S3 and restore, with the .deb from dist/ on a clean Ubuntu noble
	docker build --pull --platform $(PACKAGE_PLATFORM) --target s3-test -t $(S3_TEST_IMAGE) packaging
	docker run --rm --platform $(PACKAGE_PLATFORM) -v "$(CURDIR)":/src:ro $(S3_TEST_IMAGE) \
		bash /src/packaging/s3-test.sh

docs: ## generate Sphinx HTML documentation, including API docs
	rm -f docs/twindb_backup.rst
	# rm -f docs/modules.rst
	$(UV_RUN) sphinx-apidoc -o docs/ twindb_backup
	$(UV_RUN) $(MAKE) -C docs clean
	$(UV_RUN) $(MAKE) -C docs html
	$(BROWSER) docs/_build/html/index.html

safety: ## check the locked dependencies of every group for known security vulnerabilities
	mkdir -p build
	$(UV) export --locked --all-groups --no-emit-project --no-hashes --output-file build/requirements-locked.txt
	docker run --rm -it -v ${pwd}:/twindb-backup pyupio/safety safety check -r /twindb-backup/build/requirements-locked.txt
