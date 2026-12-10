.PHONY: all test clean

all: test

test:
	cd test && morloc make -o test main.loc
	test/test test | tee test.out
	tail -n 1 test.out | grep -qx true

clean:
	rm -rf test/test test/test-build test.out
