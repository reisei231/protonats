An application outside of this repository, with its own `buf.yaml` and local
copies of the option schemas. `scripts/standalone.sh` copies it to a temporary
directory, generates the code with Buf and with protoc, compares the results and
compiles them.
