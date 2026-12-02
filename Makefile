# Збирання: make        (Release, -O2)
#           make clean
CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
BIN      := build

all: $(BIN)/server $(BIN)/client $(BIN)/aggregator

$(BIN):
	mkdir -p $(BIN)

$(BIN)/server: src/server.cpp src/common.cpp src/common.hpp | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ src/server.cpp src/common.cpp

$(BIN)/client: src/client.cpp src/common.cpp src/common.hpp | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ src/client.cpp src/common.cpp

$(BIN)/aggregator: src/aggregator.cpp src/common.cpp src/common.hpp | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ src/aggregator.cpp src/common.cpp

clean:
	rm -rf $(BIN)

.PHONY: all clean
