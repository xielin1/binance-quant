.PHONY: check rust-fmt rust-clippy rust-test rust-check py-sync py-lint py-test py-check

check: rust-check py-check

rust-fmt:
	cargo fmt --all -- --check

rust-clippy:
	cargo clippy --workspace --all-targets -- -D warnings

rust-test:
	cargo test --workspace

rust-check: rust-fmt rust-clippy rust-test

py-sync:
	cd research && uv sync --dev

py-lint:
	cd research && uv run ruff check src tests notebooks

py-test:
	cd research && uv run pytest -v

py-check: py-lint py-test
