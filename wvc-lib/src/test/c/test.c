#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int wvlet_compile_main(char* json);

int main(int argc, char** argv) {
  // Pass the arguments as a JSON array of strings: brackets and a null terminator, then two quotes
  // and a comma for each argument
  size_t size = 3;
  for (int i = 1; i < argc; i++) {
    size += strlen(argv[i]) + 3;
  }
  char* json = malloc(size);
  if (json == NULL) {
    fprintf(stderr, "Error: out of memory\n");
    return 1;
  }

  char* end = json;
  *end++ = '[';
  for (int i = 1; i < argc; i++) {
    if (i != 1) {
      *end++ = ',';
    }
    size_t length = strlen(argv[i]);
    *end++ = '"';
    memcpy(end, argv[i], length);
    end += length;
    *end++ = '"';
  }
  *end++ = ']';
  *end = '\0';

  int result = wvlet_compile_main(json);
  free(json);
  return result;
}
