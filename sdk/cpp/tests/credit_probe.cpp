#include <atto/credit.hpp>
#include <iostream>
#include <optional>
#include <string>
int main() {
    std::optional<atto::Credit> c;
    std::string op;
    while (std::cin >> op) {
        std::uint64_t n;
        if (op == "new") { if (!(std::cin >> n)) return 2; c.emplace(n); continue; }
        if (!c) return 2;
        bool ok;
        if (op == "close") { c->close(); ok = true; }
        else {
            if (!(std::cin >> n)) return 2;
            if (op == "reserve") ok = c->reserve(n);
            else if (op == "ack") ok = c->ack(n);
            else return 2;
        }
        std::cout << ok << ' ' << c->outstanding() << '\n';
    }
}
