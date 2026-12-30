TARGET=target
SCALA_VERSION=$(shell cat ../SCALA_VERSION | xargs)
# sbt 2 emits the linked Scala Native library under the root's
# target/out/native0.5/scala-<ver>/wvc-lib/ tree instead of the sbt 1
# wvc-lib/target/scala-<ver>/ per-project location.
OUT_DIR=../target/out/native0.5/scala-$(SCALA_VERSION)/wvc-lib

ARGS:="--help"

# The tests must not write to the query history of who runs them
export WVLET_HISTORY=off

clean:
	rm -rf $(TARGET)/test-* $(OUT_DIR)/*.a $(OUT_DIR)/*.so

# check is Mac OS
ifeq ($(shell uname),Darwin)
LIB_DIRS:=$(OUT_DIR):/opt/homebrew/lib:/usr/lib
RUN_OPTS:=DYLD_LIBRARY_PATH=$(LIB_DIRS):${DYLD_LIBRARY_PATH}
LIB_SHARED:=$(OUT_DIR)/libwvlet.dylib
LIB_STATIC:=$(OUT_DIR)/libwvlet.a
else
LIB_DIRS:=$(OUT_DIR)
RUN_OPTS:=LD_LIBRARY_PATH=$(LIB_DIRS):${LD_LIBRARY_PATH}
LIB_SHARED:=$(OUT_DIR)/libwvlet.so
LIB_STATIC:=$(OUT_DIR)/libwvlet.a
endif

LIB_NAME:=wvlet
LINKER_OPTS:=$(addprefix -L, $(subst :, ,$(LIB_DIRS)))
LIBS:=-l$(LIB_NAME) -lpthread -lcrypto
# wvlet.h, the public header
INCLUDE_OPTS:=-Isrc/main/resources/scala-native

test: $(LIB_SHARED)
	$(MAKE) rust c c++ ARGS="compile 'select 1'"
	$(MAKE) c-engine c++-engine rust-engine c-udf

# sbt 2 writes $(LIB_SHARED) to ../target/out/native0.5/scala-<ver>/wvc-lib/, so nothing
# creates wvc-lib/target/ where rustc / gcc drop their test binaries. Order-only prereq.
$(TARGET):
	mkdir -p $@

$(LIB_SHARED):
	cd .. && ./sbt "wvcLib/nativeLink"

# Ensure the static library is built
$(STATIC_LIB):
	cd .. && ./sbt "wvcLib/nativeLinkStatic"

rust: $(TARGET)/test-rust
	$(RUN_OPTS) $< $(ARGS)

$(TARGET)/test-rust: src/test/rust/test.rs $(LIB_SHARED) | $(TARGET)
	rustc $(LINKER_OPTS) $< $(LIBS) -o $@

c++: $(TARGET)/test-c++
	$(RUN_OPTS) $< $(ARGS)

$(TARGET)/test-c++: src/test/c++/test.cpp $(LIB_SHARED) | $(TARGET)
	g++ $(LINKER_OPTS) $< $(LIBS) -o $@

c: $(TARGET)/test-c
	$(RUN_OPTS) $< $(ARGS)

$(TARGET)/test-c: src/test/c/test.c $(LIB_SHARED) | $(TARGET)
	gcc $(LINKER_OPTS) $< $(LIBS) -o $@

c-json: $(TARGET)/test-c-json
	$(RUN_OPTS) $<

$(TARGET)/test-c-json: src/test/c/test_json.c $(LIB_SHARED) | $(TARGET)
	gcc $(LINKER_OPTS) $< $(LIBS) -o $@

# Engine API tests; they read ../spec/tpch/data
c-engine: $(TARGET)/test-c-engine
	$(RUN_OPTS) $<

$(TARGET)/test-c-engine: src/test/c/test_engine.c $(LIB_SHARED) | $(TARGET)
	gcc $(INCLUDE_OPTS) $(LINKER_OPTS) $< $(LIBS) -o $@

c++-engine: $(TARGET)/test-c++-engine
	$(RUN_OPTS) $<

$(TARGET)/test-c++-engine: src/test/c++/test_engine.cpp $(LIB_SHARED) | $(TARGET)
	g++ -std=c++11 $(INCLUDE_OPTS) $(LINKER_OPTS) $< $(LIBS) -o $@

rust-engine: $(TARGET)/test-rust-engine
	$(RUN_OPTS) $<

$(TARGET)/test-rust-engine: src/test/rust/test_engine.rs $(LIB_SHARED) | $(TARGET)
	rustc $(LINKER_OPTS) $< $(LIBS) -o $@

# User-defined functions computed by C callbacks
c-udf: $(TARGET)/test-c-udf
	$(RUN_OPTS) $<

$(TARGET)/test-c-udf: src/test/c/test_engine_udf.c $(LIB_SHARED) | $(TARGET)
	gcc $(INCLUDE_OPTS) $(LINKER_OPTS) $< $(LIBS) -o $@

# The Python SDK's tests against this library (needs python3 with pytest)
python: $(LIB_SHARED)
	cd ../sdks/python && WVLET_LIBRARY_PATH=$(abspath $(LIB_SHARED)) WVLET_REQUIRE_NATIVE=1 \
	  WVLET_REQUIRE_UDF=1 python3 -m pytest tests -q

# The Rust crate's tests against this library (needs cargo)
rust-sdk: $(LIB_SHARED)
	cd ../sdks/rust && cargo fmt --check && \
	  WVLET_LIBRARY_PATH=$(abspath $(LIB_SHARED)) WVLET_HISTORY=off cargo test
