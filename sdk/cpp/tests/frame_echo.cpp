#include <atto/frame.hpp>
#include <iostream>
int main(){try {auto p=atto::read_frame(std::cin); atto::write_frame(std::cout,p); std::cout.flush(); return std::cout?0:3;} catch(const std::exception&) {return 2;}}
