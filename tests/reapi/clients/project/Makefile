# make, with every compile and the link through $(RUN).
RUN =
# recc finds no glibc in the search path of nixpkgs' linker, so the link says what it reads.
comma = ,
empty =
OBJECTS = a.o b.o c.o d.o main.o

program: $(OBJECTS)
	RECC_DEPS_OVERRIDE=$(subst $(empty) $(empty),$(comma),$^) RECC_OUTPUT_FILES_OVERRIDE=$@ RECC_FORCE_REMOTE=1 \
	  $(RUN) $(CC) -o $@ $^

%.o: src/%.c
	$(RUN) $(CC) -O2 -Iinclude -c -o $@ $<
