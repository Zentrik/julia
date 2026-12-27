## TPDE ##
# Optional baseline back-end for the JIT (USE_TPDE=1). Built from a pinned git commit
# against the LLVM that libjulia-codegen uses. TPDE needs a C++20 compiler and, at build
# time, a clang of the same major version as LLVM to generate its instruction encoders;
# the clang that `install-clang` provides serves as both.
include $(SRCDIR)/tpde.version

# Not tried on other platforms. TPDE itself also supports AArch64, but only writes ELF.
ifneq ($(OS)-$(ARCH),Linux-x86_64)
$(error USE_TPDE=1 is only supported on x86_64 Linux)
endif

TPDE_SRCDIR := $(SRCCACHE)/tpde-$(TPDE_SHA1)
TPDE_BUILDDIR := $(BUILDDIR)/tpde-$(TPDE_SHA1)
TPDE_CC ?= $(build_depsbindir)/clang
TPDE_CXX ?= $(build_depsbindir)/clang++
TPDE_CLANG_DIR ?= $(build_depsbindir)

TPDE_CMAKE_OPTS := -DCMAKE_BUILD_TYPE=Release
TPDE_CMAKE_OPTS += -DCMAKE_C_COMPILER="$(TPDE_CC)" -DCMAKE_CXX_COMPILER="$(TPDE_CXX)"
TPDE_CMAKE_OPTS += -DCMAKE_PROGRAM_PATH="$(TPDE_CLANG_DIR)"
TPDE_CMAKE_OPTS += -DLLVM_DIR="$(build_libdir)/cmake/llvm"
TPDE_CMAKE_OPTS += -DTPDE_TARGETS=x86_64
TPDE_CMAKE_OPTS += -DTPDE_INCLUDE_TESTS=OFF -DTPDE_LOGGING=OFF -DTPDE_ENABLE_LLVM_PLUGIN=OFF

# The repository's submodules are needed, so this is a git checkout rather than a tarball.
$(TPDE_SRCDIR)/source-extracted:
	rm -rf $(TPDE_SRCDIR)
	mkdir -p $(TPDE_SRCDIR)
	git -C $(TPDE_SRCDIR) init -q
	git -C $(TPDE_SRCDIR) fetch -q --depth 1 $(TPDE_GIT_URL) $(TPDE_SHA1)
	git -C $(TPDE_SRCDIR) checkout -q FETCH_HEAD
	git -C $(TPDE_SRCDIR) submodule -q update --init --depth 1 deps/fadec deps/disarm
	echo 1 > $@

# Patches that are not upstream yet; see the header of each. Their tests are left out.
$(TPDE_SRCDIR)/tpde-fminimum.patch-applied: $(TPDE_SRCDIR)/source-extracted
	cd $(dir $@) && patch -p1 -f < $(SRCDIR)/patches/tpde-fminimum.patch
	echo 1 > $@

$(TPDE_SRCDIR)/tpde-i128-ext.patch-applied: $(TPDE_SRCDIR)/tpde-fminimum.patch-applied
	cd $(dir $@) && patch -p1 -f < $(SRCDIR)/patches/tpde-i128-ext.patch
	echo 1 > $@

$(TPDE_SRCDIR)/tpde-returns-twice.patch-applied: $(TPDE_SRCDIR)/tpde-i128-ext.patch-applied
	cd $(dir $@) && patch -p1 -f < $(SRCDIR)/patches/tpde-returns-twice.patch
	echo 1 > $@

$(TPDE_SRCDIR)/tpde-swiftcc.patch-applied: $(TPDE_SRCDIR)/tpde-returns-twice.patch-applied
	cd $(dir $@) && patch -p1 -f < $(SRCDIR)/patches/tpde-swiftcc.patch
	echo 1 > $@

$(TPDE_SRCDIR)/tpde-debug-info.patch-applied: $(TPDE_SRCDIR)/tpde-swiftcc.patch-applied
	cd $(dir $@) && patch -p1 -f < $(SRCDIR)/patches/tpde-debug-info.patch
	echo 1 > $@

$(TPDE_BUILDDIR)/build-configured: $(TPDE_SRCDIR)/tpde-debug-info.patch-applied | $(build_prefix)/manifest/llvm $(build_prefix)/manifest/llvm-tools $(build_prefix)/manifest/clang
	mkdir -p $(dir $@)
	cd $(dir $@) && $(CMAKE) $(TPDE_SRCDIR) $(TPDE_CMAKE_OPTS)
	echo 1 > $@

$(TPDE_BUILDDIR)/build-compiled: $(TPDE_BUILDDIR)/build-configured
	$(CMAKE) --build $(dir $<) --target tpde tpde_llvm
	echo 1 > $@

$(build_prefix)/manifest/tpde: $(TPDE_BUILDDIR)/build-compiled | $(build_prefix)/manifest
	mkdir -p $(build_libdir) $(build_includedir)
	cp $(TPDE_BUILDDIR)/tpde-llvm/libtpde_llvm.a $(TPDE_BUILDDIR)/tpde/libtpde.a $(build_libdir)/
	cp $(TPDE_BUILDDIR)/tpde/deps/fadec/libfadec.a $(TPDE_BUILDDIR)/tpde/deps/disarm/libdisarm64.a $(build_libdir)/
	rm -rf $(build_includedir)/tpde-llvm
	cp -R $(TPDE_SRCDIR)/tpde-llvm/include/tpde-llvm $(build_includedir)/
	echo tpde-$(TPDE_SHA1) > $@

clean-tpde:
	-rm -f $(TPDE_BUILDDIR)/build-configured $(TPDE_BUILDDIR)/build-compiled
	-rm -f $(build_prefix)/manifest/tpde

distclean-tpde:
	rm -rf $(TPDE_SRCDIR) $(TPDE_BUILDDIR)

get-tpde: $(TPDE_SRCDIR)/source-extracted
extract-tpde: get-tpde
configure-tpde: $(TPDE_BUILDDIR)/build-configured
compile-tpde: $(TPDE_BUILDDIR)/build-compiled
fastcheck-tpde: check-tpde
check-tpde: compile-tpde
install-tpde: $(build_prefix)/manifest/tpde
