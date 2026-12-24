BPFTOOL ?= $(firstword $(wildcard /usr/lib/linux-tools/*/bpftool) bpftool)
B := build
$(B)/jlprof: jlprof.cpp jlprof.h $(B)/jlprof.skel.h
	g++ -std=c++20 -O2 -g -Wall -I$(B) -I. $< -o $@ -lbpf -ldw -lelf -lpthread
$(B)/jlprof.skel.h: $(B)/jlprof.bpf.o
	$(BPFTOOL) gen skeleton $< > $@
$(B)/jlprof.bpf.o: jlprof.bpf.c jlprof.h $(B)/vmlinux.h
	clang -O2 -g -target bpf -D__TARGET_ARCH_x86 -I$(B) -I. -c $< -o $@
$(B)/vmlinux.h:
	mkdir -p $(B)
	$(BPFTOOL) btf dump file /sys/kernel/btf/vmlinux format c > $@
clean:
	rm -rf $(B)
