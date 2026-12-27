.PHONY: coverage test bench storm load stream shared verify clean

test:
	python3 -m pytest -q

bench:
	PYTHONPATH=src python3 scripts/bench_overhead.py

storm:
	PYTHONPATH=src python3 scripts/storm_429.py

load:
	PYTHONPATH=src python3 scripts/load_test.py

stream:
	PYTHONPATH=src python3 scripts/bench_stream.py

shared:
	PYTHONPATH=src python3 scripts/bench_shared.py

# All measurements, and a hard failure if the storm loses a request.
verify: test storm bench load stream shared

clean:
	rm -rf .pytest_cache src/*.egg-info

coverage:
	PYTHONPATH=src python3 scripts/coverage.py
