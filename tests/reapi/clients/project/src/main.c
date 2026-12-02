#include <stdio.h>
int a(void), b(void), c(void), d(void);
int main(void) {
  printf("%d %d %d %d\n", a(), b(), c(), d());
  return 0;
}
