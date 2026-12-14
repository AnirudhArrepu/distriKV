CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -pthread
SRC := src/main.cpp src/raft.cpp src/lsm.cpp
OBJ := $(SRC:.cpp=.o)
TARGET := distriKV

all: $(TARGET)

$(TARGET): $(OBJ)
	$(CXX) $(CXXFLAGS) -o $@ $(OBJ)

%.o: %.cpp
	$(CXX) $(CXXFLAGS) -c $< -o $@

clean:
	rm -f $(OBJ) $(TARGET)

.PHONY: all clean
