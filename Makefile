.PHONY: all clean test

all:
	cmake -S . -B build/cpp -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
	cmake --build build/cpp

clean:
	if test -f build/cpp/CMakeCache.txt; then cmake --build build/cpp --target clean; fi

test: all
	ctest --test-dir build/cpp --output-on-failure
	uv run --locked python -m unittest ems.test_monitor deploy.test_recovery
	uv run --locked python -m pytest tests/ -q
