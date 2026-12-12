BEGIN {
    split("view click add_to_cart purchase refund", types, " ")
    for (id = 1; id <= 5000000; id++) {
        if (id % 10000 == 0) {
            print "broken row"
            continue
        }

        type = types[(id - 1) % 5 + 1]
        cents = (type == "view" || type == "click") ? 0 : id % 120000
        printf "%d,%d,%s,2026-11-%02dT12:%02d:00Z,%d.%02d\n",
            id, (id * 17) % 100000 + 1, type, (id - 1) % 30 + 1,
            (id * 7) % 60, int(cents / 100), cents % 100
    }
}
