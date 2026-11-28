# Dev-only image that runs the Python E2E tests (tests/) for hack/e2e/run.sh.
# The tests directory is mounted at run time. Versions follow pyproject.toml.
FROM python:3.13-slim

RUN pip install --no-cache-dir \
    "pymongo>=4.19.0,<5" \
    "pytest>=9.1.1,<10" \
    "pytest-timeout>=2.4.0,<3" \
    "requests>=2.34.2,<3"

WORKDIR /work

ENTRYPOINT ["python", "-m", "pytest"]
