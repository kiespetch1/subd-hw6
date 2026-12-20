# Входные файлы по порядку: reference.txt, ledger.txt, balances.txt
FILENAME == ARGV[1] {
    if ($1 == "B") reference[$2] = $3
    next
}
FILENAME == ARGV[2] {
    ledger[$1] += $3
    change[$1, ++posted[$1]] = ledger[$1]
    next
}
{
    last[$1] = $2
    if (change[$1, ++updates[$1]] != $2) different[$1] = 1
}
END {
    for (a in reference) {
        if (posted[a] != updates[a] || different[a]) sequence++
        if (ledger[a] != reference[a]) journal++
        if (last[a] != ledger[a]) balance++
        if (last[a] != reference[a]) incorrect++
    }
    printf "Счета с отличиями от эталона по сумме проводок: %d\n", journal
    printf "Счета с отличиями последнего баланса от суммы проводок: %d\n", balance
    printf "Счета с отличиями последнего баланса от эталона: %d\n", incorrect
    printf "Счета с расхождениями в последовательности обновлений: %d\n", sequence
}
