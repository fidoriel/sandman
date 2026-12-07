# Lean + Mathlib (prebuilt cache) for PutnamBench. Tasks and prompt are mounted at run time.
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
    git curl ca-certificates python3 && rm -rf /var/lib/apt/lists/*
RUN useradd -m agent
USER agent
ENV PATH=/home/agent/.elan/bin:$PATH
RUN curl -sSf https://raw.githubusercontent.com/leanprover/elan/master/elan-init.sh | sh -s -- -y --default-toolchain none
WORKDIR /project
USER root
RUN chown agent /project
USER agent
COPY --chown=agent PutnamBench/lean4/lakefile.lean PutnamBench/lean4/lake-manifest.json PutnamBench/lean4/lean-toolchain /project/
RUN mkdir src && lake exe cache get \
 && echo 'import Mathlib' > /tmp/t.lean && lake env lean /tmp/t.lean
COPY --chown=agent check.py /usr/local/bin/check.py
WORKDIR /work
