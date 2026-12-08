#pragma once
#include <cstdint>
#include <istream>
#include <ostream>
#include <vector>
#include <stdexcept>
namespace atto { inline constexpr uint32_t max_frame=1u<<20; inline std::vector<char> read_frame(std::istream& in){unsigned char h[4];if(!in.read(reinterpret_cast<char*>(h),4))throw std::runtime_error("header");uint32_t n=(uint32_t(h[0])<<24)|(uint32_t(h[1])<<16)|(uint32_t(h[2])<<8)|h[3];if(!n||n>max_frame)throw std::runtime_error("length");std::vector<char>b(n);if(!in.read(b.data(),n))throw std::runtime_error("payload");return b;} inline void write_frame(std::ostream& out,const std::vector<char>& b){if(b.empty()||b.size()>max_frame)throw std::runtime_error("length");auto n=uint32_t(b.size());unsigned char h[]={static_cast<unsigned char>(n>>24),static_cast<unsigned char>(n>>16),static_cast<unsigned char>(n>>8),static_cast<unsigned char>(n)};if(!out.write(reinterpret_cast<const char*>(h),4).write(b.data(),n))throw std::runtime_error("write");} }
