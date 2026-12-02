#include <workerd/util/cow283-stage.h>
#include <cassert>
int main() {
 auto id=cow283::identity("{\"invocationId\":\"node-1.1-example\",\"x\":1}");
 assert(strcmp(id.data(),"node-1.1-example")==0);
 for(unsigned i=0;i<10;i++) cow283::mark(i+1,id);
}
