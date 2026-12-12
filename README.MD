## Hadoop и MapReduce

![](screenshots/hadoop-blocks.png)

`Map output records` считает записи до Combiner, поэтому в обоих запусках их 4 999 500. Combiner снизил `Reduce input records` с 4 999 500 до 75, суммируя количество и `amount` по каждому из 5 типов событий в каждой из 15 задач Map.

![](screenshots/hadoop-combiner.png)

**Гипотеза.** При отключении одного DataNode у каждого блока останутся две доступные реплики. Чтение файла и MapReduce продолжат работать. После возврата узла число реплик восстановится до трёх.

**Результат.** При отключении узла `fsck` показал 15 недореплицированных блоков. Удалось прочитать все 5 млн строк и получить прежние результаты MapReduce. После возврата узла недореплицированных блоков не осталось.

![](screenshots/hadoop-outage.png)

## ClickHouse

### Число событий по часам и типам

![](screenshots/clickhouse-hourly.png)

### Топ-10 пользователей по сумме покупок

![](screenshots/clickhouse-top.png)

### Квантили `amount` по странам (0.5, 0.9, 0.99)

![](screenshots/clickhouse-quantiles.png)

## Redis

Весь лидерборд хранится в одном ключе, поэтому его вытеснение удалило бы результаты всех игроков. С `noeviction` при нехватке памяти Redis отклонит запись и сохранит рейтинг.

![](screenshots/resid-load.png)

![](screenshots/redis-top.png)

![](screenshots/redis-state.png)
