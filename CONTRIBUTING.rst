.. highlight:: shell

============
Contributing
============

Contributions are welcome, and they are greatly appreciated! Every
little bit helps, and credit will always be given.

You can contribute in many ways:

Types of Contributions
----------------------

Report Bugs
~~~~~~~~~~~

Report bugs at https://github.com/twindb/backup/issues.

If you are reporting a bug, please include:

* Your operating system name and version.
* Any details about your local setup that might be helpful in troubleshooting.
  It is helpful if you post stack traces and a tool output with the ``--debug`` option.
* Detailed steps to reproduce the bug.

Fix Bugs
~~~~~~~~

Look through the GitHub issues for bugs. Anything tagged with "bug"
and "help wanted" is open to whoever wants to implement it.

Implement Features
~~~~~~~~~~~~~~~~~~

Look through the GitHub issues for features. Anything tagged with "enhancement"
and "help wanted" is open to whoever wants to implement it.

Write Documentation
~~~~~~~~~~~~~~~~~~~

**TwinDB Backup** could always use more documentation, whether as part of the
official TwinDB Backup docs, in docstrings, or even on the web in blog posts,
articles, and such.

Submit Feedback
~~~~~~~~~~~~~~~

The best way to send feedback is to file an issue at https://github.com/twindb/backup/issues.

If you are proposing a feature:

* Explain in detail how it would work.
* Keep the scope as narrow as possible, to make it easier to implement.
* Remember that this is a volunteer-driven project, and that contributions
  are welcome :)

Get Started!
------------

Ready to contribute? Here's how to set up TwinDB Backup for local development.

1. Fork the TwinDB Backup repo on GitHub.
2. Clone your fork locally:

.. code-block:: console

    $ git clone git@github.com:your_name_here/backup.git twindb_backup

3. Install `uv <https://docs.astral.sh/uv/getting-started/installation/>`_
   0.13.13 or newer, then create the development environment in ``.venv``:

.. code-block:: console

    $ cd twindb_backup
    $ make bootstrap

``make bootstrap`` runs ``uv sync --locked``. It uses Python 3.15, as in
``.python-version`` and CI, and uv installs it if you don't have it.
It installs TwinDB Backup in editable mode with the exact versions from ``uv.lock``:
the runtime dependencies and the ``dev`` and ``docs`` dependency groups.
The make targets run each tool with ``uv run --locked``, so you don't need to activate ``.venv``.

TwinDB Backup itself requires Python 3.11.5 or newer. Sphinx 9.2, in the ``docs`` group,
requires Python 3.13, and uv refuses to sync that group on an older Python.
To check the runtime dependencies alone on the oldest supported Python, leave out both groups:
``uv sync --locked --no-default-groups --python 3.11.5``.
Run ``make bootstrap`` afterwards to return to the development environment.

4. Create a branch for local development:

.. code-block:: console

    $ git checkout -b name-of-your-bugfix-or-feature

Now you can make your changes locally.

5. When you're done making changes, check that your changes pass lint and the tests:

.. code-block:: console

    $ make lint
    $ make test


6. Commit your changes and push your branch to GitHub:

.. code-block:: console

    $ git add .
    $ git commit -m "Your detailed description of your changes."
    $ git push origin name-of-your-bugfix-or-feature

7. Submit a pull request through the GitHub website.

Dependencies
------------

``pyproject.toml`` is the only place to declare dependencies, with compatible version ranges.
The runtime dependencies are in ``[project]``. The development tools are in the ``dev`` group,
and Sphinx is in the ``docs`` group. ``uv.lock`` pins the exact versions that development,
CI and Read the Docs install.

``make bootstrap``, ``make lint``, ``make test`` and CI never change ``uv.lock``.
If ``pyproject.toml`` no longer matches it, they fail. ``uv lock --check`` runs the same check.

To change a dependency:

1. Edit its range in ``pyproject.toml``, or use ``uv add``. For example,
   ``uv add --group dev "pytest-timeout ~= 2.4"``.
2. Run ``make lock``. It runs ``uv lock``, which changes only what your edit requires
   and keeps every other locked version.
3. Run ``make bootstrap lint test``.
4. Commit ``pyproject.toml`` and ``uv.lock`` together.

To upgrade within the existing ranges, run ``uv lock --upgrade-package <name>`` for one package,
or ``make upgrade-requirements`` (``uv lock --upgrade``) for all of them. Then follow steps 3 and 4.

Package
-------

CI builds the .deb for Ubuntu noble on every pull request, tests it and uploads it as an artifact of the Package
workflow. To do the same locally you need Docker. Everything runs in containers, for amd64:

.. code-block:: console

    $ PACKAGE_VERSION_SUFFIX=+local make package
    $ make package-smoke-test
    $ make package-upgrade-test
    $ make package-s3-test

``packaging/README.rst`` describes how the package is built and what the tests check.

Version
-------

bumpversion updates the version everywhere, the install commands in ``README.rst`` and ``docs/installation.rst``
included, and commits the change. Its rules are in ``setup.cfg``. It doesn't start on Python 3.15, so run it on 3.14
(``major``, ``minor`` or ``patch``):

.. code-block:: console

    $ uv tool run --python 3.14 --from bump2version bumpversion minor

Releasing
---------

A release has one file, the .deb for Ubuntu noble on amd64. The Release workflow builds and tests it when a version tag
is pushed, and makes a draft of the GitHub release. A person reads it and publishes it.

1. On a branch, write the release notes in ``packaging/release-notes/<version>.md``, for users. Start from
   ``git log <last version>..master``, and lay them out like the file of the last release. The package's address is in
   them, and ``@SHA256@`` where its SHA-256 goes. GitHub shows a line break in a release as a line break, so don't wrap
   the lines.
2. On the same branch, bump the version as in `Version`_. Open a pull request with both and merge it.
   From then on the install commands in the docs name the new version, which works only after the last step.
3. Tag the merge commit on ``master`` with the version, without a ``v``, and push the tag:

.. code-block:: console

    $ git fetch origin
    $ git tag 4.0.0 origin/master
    $ git push origin 4.0.0

4. Wait for the Release workflow. It stops before it builds anything if the tag isn't the version at that commit, the
   commit isn't on ``master``, the version has no release notes, or the release is already published. Then it runs what
   a pull request runs, and puts the package that passed in a draft.
5. If all its jobs are green, read the draft on the `Releases <https://github.com/twindb/backup/releases>`_ page,
   which shows it to maintainers only. You can still edit its text there.
6. Publish it: start the same workflow for the tag, with the SHA-256 of the package from the draft that you have read.
   The last step of the run that made the draft prints this command with the right SHA-256.
   ``Run workflow`` on the workflow's page does the same, if you choose the tag there and not a branch:

.. code-block:: console

    $ gh workflow run release.yml --repo twindb/backup --ref 4.0.0 -f sha256=<SHA-256 of the package>

7. Try the install commands in ``docs/installation.rst``.

Don't publish with the button on the release's page. The workflow has one run at a time for a tag, so its publication
and an update of the draft wait for each other. The button waits for nothing: a draft that is published during an update
can end up with the notes of one build and the package of another. The workflow also publishes only if the package in the
draft and its notes have the SHA-256 that you gave, and the run that made the draft passed for the commit that the tag
is on.

If the workflow fails for a reason outside the commit, run it again. It updates the draft, and replaces what you edited
there, so read it again before you publish it. GitHub keeps only one waiting run for a tag and cancels an older one.
The workflow never changes a published release: to correct one, release another version.

Pull Request Guidelines
-----------------------

Before you submit a pull request, check that it meets these guidelines:

- The pull request should include tests.
- If the pull request adds functionality, the docs should be updated.
  Put your new functionality into a function with a docstring, and add the feature to the list in ``README.rst``.
- The pull request should work for Python 3.15, which CI and the documented install use.
- If the pull request changes dependencies, it should include the updated ``uv.lock``.
- Check that the Tests and Package workflows pass on your pull request in GitHub Actions.
