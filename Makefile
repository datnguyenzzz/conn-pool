PROFILE_DIR ?= profiles
BENCH ?= .
BENCHTIME ?= 30s

.PHONY: all test bench bench-profile profile clean

all: test

test:
	go test -v -race ./...

bench:
	go test -run=^$$ -bench=$(BENCH) -benchmem -benchtime=$(BENCHTIME) ./...

bench-profile: profile

profile:
	@mkdir -p $(PROFILE_DIR)
	go test -run=^$$ -bench=$(BENCH) -benchmem -benchtime=$(BENCHTIME) \
		-cpuprofile=$(PROFILE_DIR)/cpu.prof \
		-memprofile=$(PROFILE_DIR)/mem.prof \
		./...
	@echo "Profiles saved to $(PROFILE_DIR)/ (cpu.prof, mem.prof, block.prof, mutex.prof)"

clean:
	rm -rf $(PROFILE_DIR)
