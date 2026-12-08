#include <atto/frame.hpp>
#include <sstream>
int main(){std::stringstream s;atto::write_frame(s,{'{','}'});if(atto::read_frame(s)!=std::vector<char>{'{','}'})return 1;std::stringstream bad(std::string(4,'\0'));try{atto::read_frame(bad);return 2;}catch(const std::runtime_error&){}return 0;}
