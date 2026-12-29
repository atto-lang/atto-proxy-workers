# Local mutation evidence

Against exact Go source blob 9a9d8a7c80d28d0b4ae04312e5ae766b020112a0 and test blob ab6670f11ebb2c75d93d3487fbc8d755b8fa7baa, six temporary mutants were compiled and rejected by go test -count=1: omit outstanding window bound; omit ACK upper bound; omit ACK lower bound; omit counter overflow guard; omit closed guard on reserve; omit closed guard on ACK. Original restored, hashes rechecked, both tests passed again (187 states / 3822 comparisons plus overflow and replay). This is local isolated-module evidence, not hosted CI or compiler parity.
