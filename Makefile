.PHONY: test bench storm load verify clean

test:
	python3 -m pytest -q

bench:
	PYTHONPATH=src python3 scripts/bench_overhead.py

storm:
	PYTHONPATH=src python3 scripts/storm_429.py

load:
	PYTHONPATH=src python3 scripts/load_test.py

# All three measurements, and a hard failure if the storm loses a request.
verify: test storm bench load

clean:
	rm -rf .pytest_cache src/*.egg-info
