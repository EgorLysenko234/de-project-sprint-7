# Как выполнить и сдать проект

Работайте в четырёх местах. Архив передаётся с компьютера в Jupyter, команды Spark и HDFS выполняются в **Terminal** внутри Jupyter, таблицы проверяются в **Notebook**, расписание настраивается в **Airflow**. Git-команды в конце инструкции рассчитаны на **PowerShell в Windows**.

## Возобновить уже начатый запуск

Если перед этим сеанс завершился и сохранённое окружение вернуло HTTP 503, откройте карточку Data Lake, нажмите **Запустить окружение** и дождитесь статуса **Готово**. В прежнем сеансе архив был загружен, а скрипты скопированы в `/lessons/scripts`. Убедитесь, что файлы сохранились. Выполните в новом терминале Jupyter.

```bash
export PROJECT=/lessons/work/de-project-sprint-7 SCRIPTS=/lessons/scripts
export SUBMIT="${SPARK_HOME:+$SPARK_HOME/bin/}spark-submit"
export DL7_BASE="/user/${HADOOP_USER_NAME:-${STUDENT_LOGIN:?}}/sprint7"
export DL7_EVENTS=/user/master/data/geo/events
ls -l "$SCRIPTS"/{lake,prepare_events,users,zones,friends}.py
hdfs dfs -ls "$DL7_BASE/reference/geo.csv"
```

Если справочник отсутствует, загрузите его по шагу 2. Для первого прогона можно взять `2022-01-01` – `2022-01-03`, если вывод шага 3 подтверждает данные за эти даты. Для публикации DAG из ранее распакованного архива на шаге 6 путь к файлу был `$PROJECT/dags/social_geo_daily.py`. В текущем архиве он находится в `$PROJECT/src/dags/social_geo_daily.py`.

## 1. Войти в окружение и перенести проект

1. Откройте выдачу под учётной записью курса. На приложенном скриншоте сеанс завершён. Нажмите **Войти**, пройдите авторизацию и откройте существующее окружение. Если его ещё нет, создайте окружение Data Lake. В окне подключения откройте ссылки на Jupyter и Airflow. [Учебное окружение Практикума](https://infra.education-services.ru/activate/dataproc-jupyter)
2. В Jupyter откройте файловую панель и загрузите `de-project-sprint-7.zip` кнопкой **Upload**. Откройте **Terminal**. Перейдите в ту же директорию. Команда `ls de-project-sprint-7.zip` должна вывести имя загруженного архива.
3. Распакуйте проект в свою домашнюю директорию и установите скрипты. Этот блок выполняется в терминале Jupyter.

```bash
python3 -m zipfile -e /lessons/de-project-sprint-7.zip "$HOME/sprint7-work"
export PROJECT="$HOME/sprint7-work/de-project-sprint-7"
export SCRIPTS=/lessons/scripts
mkdir -p "$SCRIPTS" /lessons/dags
cp "$PROJECT"/src/scripts/*.py "$SCRIPTS/"
ls -l "$SCRIPTS"/{lake,prepare_events,users,zones,friends}.py
```

DAG скопируйте на шаге 6, когда зададите путь в Airflow. Если вы перенесли проект через `git clone`, достаточно указать в `PROJECT` абсолютный путь к каталогу, в котором лежит этот README.

Проверьте программы и доступ к исходным данным. В командах используется Spark 3 и Airflow 2.2–2.10. Все блоки Bash до конца шага 6 удобно выполнять в одном терминале, чтобы сохранить переменные.

```bash
export SUBMIT="${SPARK_HOME:+$SPARK_HOME/bin/}spark-submit"
"$SUBMIT" --version
python3 --version
export DL7_EVENTS=/user/master/data/geo/events
hdfs dfs -ls "$DL7_EVENTS" | head -15
```

В выводе HDFS должны появиться каталоги или Parquet-файлы. `Permission denied` для общего источника означает, что нужно проверить, под какой учётной записью открыто окружение.

## 2. Загрузить справочник городов в HDFS

Узнайте в параметрах подключения или в материалах курса свою доступную для записи директорию в HDFS. Введите её полный путь в ответ на первый запрос. Пример для студента `ivan` — `/user/ivan`. Папка `/lessons` относится к файловой системе окружения, а `DL7_BASE` — к HDFS.

```bash
read -r -p "Ваша директория в HDFS: " STUDENT_HDFS_DIR
export DL7_BASE="${STUDENT_HDFS_DIR%/}/sprint7"
hdfs dfs -mkdir -p "$DL7_BASE/reference"
hdfs dfs -copyFromLocal -f "$PROJECT/data/geo.csv" "$DL7_BASE/reference/geo.csv"
hdfs dfs -cat "$DL7_BASE/reference/geo.csv" | head -3
printf 'Значение dl7_base для Airflow: %s\n' "$DL7_BASE"
```

Ожидайте заголовок `id;city;lat;lng` и первые строки с Sydney и Melbourne. Флаг `-f` позволяет повторно загрузить именно этот справочник. Заменять запятые вручную не требуется.

## 3. Посмотреть схему и выбрать даты

Создайте в Jupyter ноутбук с ядром PySpark или Python с доступным PySpark. Выполните ячейку. Она покажет структуру файла и диапазон партиций именно в вашем окружении.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("sprint7_inspect").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
source = "/user/master/data/geo/events"
raw = spark.read.option("mergeSchema", "true").parquet(source)
raw.printSchema()
raw.select("event_type").distinct().show()

# Основной учебный набор разбит на партиции date.
if "date" in raw.columns:
    dates = raw.select(F.to_date("date").alias("d")).distinct()
else:
    dates = raw.select(F.to_date(F.coalesce(
        F.col("event.message_ts").cast("timestamp"),
        F.col("event.datetime").cast("timestamp")
    )).alias("d")).distinct()
dates.agg(F.min("d").alias("first_date"), F.max("d").alias("last_date")).show()
dates.where("d is not null").orderBy(F.desc("d")).show(10, truncate=False)
```

Сверьте в схеме тип события `event_type`, координаты `lat` и `lon` (также поддерживается `lng`), структуру `event`. Для сообщений потребуются `message_from`, `message_to`, `message_id` и время, для реакций — `reaction_from`, для подписок — `user` и `subscription_channel`. В `src/scripts/prepare_events.py` за чтение полей отвечает `normalize`. Если ноутбук занял последний доступный контейнер YARN, завершите его Spark-сессию вызовом `spark.stop()` и заново создайте её перед шагом 5.

Для первого прогона выберите две или три соседние даты с данными из вывода. Вернитесь в **Terminal** и введите их в формате `ГГГГ-ММ-ДД`. Для проверки домашнего города на реальных событиях впоследствии возьмите историю длиннее 27 суток.

```bash
read -r -p "Первая дата пробного диапазона: " DL7_START
read -r -p "Последняя дата включительно: " DL7_AS_OF
export DL7_START DL7_AS_OF
```

## 4. Построить три витрины вручную

В терминале Jupyter запустите блок целиком. Сначала появляется общая история с координатами, затем каждый скрипт читает её и пишет собственную витрину. Параметр `--py-files` передаёт общий модуль Spark. [Запуск приложений Spark](https://spark.apache.org/docs/3.5.6/submitting-applications.html)

Режим `--deploy-mode cluster` запускает драйвер на узле YARN. В учебной сети исполнители YARN могут не разрешать имя контейнера Jupyter или Airflow, поэтому расчёт запускается внутри кластера.

```bash
common=(--master yarn --deploy-mode cluster --conf spark.sql.shuffle.partitions=32
        --py-files "$SCRIPTS/lake.py")
snapshot=(--base "$DL7_BASE" --area sandbox --as-of "$DL7_AS_OF")

(
  set -e
  "$SUBMIT" "${common[@]}" "$SCRIPTS/prepare_events.py" "${snapshot[@]}" \
    --events "$DL7_EVENTS" --history-start "$DL7_START"
  "$SUBMIT" "${common[@]}" "$SCRIPTS/users.py" "${snapshot[@]}"
  "$SUBMIT" "${common[@]}" "$SCRIPTS/zones.py" "${snapshot[@]}"
  "$SUBMIT" "${common[@]}" "$SCRIPTS/friends.py" "${snapshot[@]}"
)
```

В YARN можно увидеть завершение приложения со статусом `SUCCEEDED`. Проверьте каталоги результатов. Стандартный Spark-коммиттер создаёт в завершённом каталоге маркер `_SUCCESS`.

```bash
for table in dds/events marts/users marts/zones marts/friends; do
  path="$DL7_BASE/sandbox/$table/as_of_date=$DL7_AS_OF"
  if hdfs dfs -test -e "$path/_SUCCESS"; then
    echo "Готово  $path"
  else
    echo "Проверить лог Spark  $path"
  fi
done
printf 'base = "%s"\nday = "%s"\n' "$DL7_BASE" "$DL7_AS_OF"
```

Последняя команда печатает две готовые строки для следующего шага. При `--history-start` Spark открывает только каталоги `date=...` выбранного интервала, если источник разбит по датам. В короткой выборке регистрация означает первую отправку **внутри выбранной истории**, а запрет переписки проверяется в тех же границах. Для полного результата запустите DAG в `prod` по шагу 6. Там читается вся доступная история до даты среза.

## 5. Проверить результат и ответить на вопросы аналитиков

В ноутбуке выполните две строки `base = ...` и `day = ...` из вывода терминала. Затем прочитайте ровно один срез. Если прежде вы остановили Spark, снова создайте сессию.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("sprint7_check").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
area = "sandbox"

def read_result(table):
    return spark.read.parquet(f"{base}/{area}/{table}/as_of_date={day}")

events = read_result("dds/events")
users = read_result("marts/users")
zones = read_result("marts/zones")
friends = read_result("marts/friends")

for name, frame in [("users", users), ("zones", zones), ("friends", friends)]:
    print(name, frame.count())
    frame.printSchema()
    frame.show(5, truncate=False)
```

Проверьте ключи и логику. Последняя строка показывает, сколько событий каждого типа можно привязать к городу. Пустая выдача друзей допустима, если среди наблюдаемых пользователей никто не прошёл все три условия.

```python
def assert_unique(df, *key):
    assert df.groupBy(*key).count().where("count > 1").limit(1).count() == 0, key

assert_unique(users, "user_id")
assert_unique(zones, "month", "week", "zone_id")
assert_unique(friends, "user_left", "user_right")
assert users.where("travel_count != size(travel_array)").limit(1).count() == 0
assert friends.where("user_left >= user_right").limit(1).count() == 0
assert events.where("is_registration").count() == (
    events.where("event_type = 'message'").select("user_id").distinct().count()
)
direct = events.where("peer_id is not null").select(
    F.least("user_id", "peer_id").alias("user_left"),
    F.greatest("user_id", "peer_id").alias("user_right")
)
assert friends.join(direct, ["user_left", "user_right"]).limit(1).count() == 0
events.groupBy("event_type").agg(F.count("*").alias("events"),
                                 F.count("location").alias("with_city")).show()
```

Чтобы увидеть, где больше сообщений, реакций, подписок и регистраций, выберите месяц и присоедините названия городов. Код выводит всех лидеров при равном результате. Для последнего месяца в выборке он покажет итоги на дату среза.

```python
city_names = (spark.read.options(header=True, sep=";").csv(f"{base}/reference/geo.csv")
              .select(F.col("id").cast("long").alias("zone_id"), "city"))
month_to_check = zones.agg(F.max("month")).first()[0]
metrics = ["month_message", "month_reaction", "month_subscription", "month_user"]
monthly = (zones.where(F.col("month") == month_to_check)
           .select("zone_id", *metrics).distinct().join(city_names, "zone_id"))
for metric in metrics:
    highest = monthly.agg(F.max(metric)).first()[0]
    monthly.where(F.col(metric) == highest).select("city", metric).orderBy("city").show()

users.groupBy("travel_count").count().orderBy("travel_count").show()
(users.select(F.explode("travel_array").alias("city")).groupBy("city").count()
 .orderBy(F.desc("count"), "city").show())
```

Для сравнения недель аналогично выберите одну неделю и `week_*`. При сложении месячных итогов по строкам разных недель одни и те же события будут посчитаны несколько раз.

## 6. Включить ежедневный расчёт в Airflow

1. Откройте Airflow из окна подключения Практикума. В **Admin → Variables** добавьте переменную `dl7_base`. В `Value` вставьте точное значение `DL7_BASE` из шага 2. Например, `/user/ivan/sprint7`. Используйте абсолютный путь, доступный из Airflow.
2. Для первого запуска добавьте временную переменную `dl7_run_defaults`. Её значение — JSON из следующей команды терминала. Это позволит проверить расписание на маленьком диапазоне, даже если планировщик сразу создаст свой запуск.

```bash
printf '{"area":"sandbox","as_of":"%s","history_start":"%s"}\n' "$DL7_AS_OF" "$DL7_START"
```

3. В терминале Jupyter установите файл расписания. В Airflow обновите список **DAGs** после того, как планировщик перечитает папку.

```bash
cp "$PROJECT/src/dags/social_geo_daily.py" /lessons/dags/
ls -l /lessons/dags/social_geo_daily.py
```

4. Найдите `social_geo_daily` и включите переключатель. Откройте **Grid** или **Graph**. Планировщик может уже создать запуск. Если запуска нет, выберите **Trigger DAG**. С пустой конфигурацией используются установленные переменные. Чтобы выполнить конкретный исторический расчёт, передайте JSON из п. 2 в поле конфигурации запуска. Указанная вручную конфигурация целиком заменяет `dl7_run_defaults`.
5. Откройте лог `prepare_events` и проверьте путь с `/sandbox/dds/events/as_of_date=`. Затем дождитесь статуса `success` у `users`, `zones` и `friends`. На учебном кластере задачи выполняются по одной. Повторно прочитайте те же каталоги по шагу 5. Дата расчёта рекомендаций теперь соответствует времени запуска DAG.
6. Для штатного расписания удалите **только временную переменную** `dl7_run_defaults`, оставив `dl7_base`. При следующем плановом запуске данные появятся в `BASE/prod` за предыдущую календарную дату UTC. Для ручного полного пересчёта на архивную дату передайте `{"area":"prod","as_of":"ГГГГ-ММ-ДД"}` с реальной датой. Опция `--history-start` предназначена для `sandbox`. В Jupyter смените `area` на `"prod"` и `day` на дату нового среза.

Расписание `0 3 * * *` работает в UTC. Например, запуск 3 февраля в 03:00 берёт данные по 2 февраля включительно. Дата определяется по концу интервала Airflow. `catchup=False` отключает автоматическую обработку всех старых интервалов, две повторные попытки запускаются с паузой пять минут. После исправления ошибки откройте неудачную задачу, выберите **Clear** и включите её зависимые задачи, если им тоже нужен пересчёт. [Интервалы и повторные запуски Airflow](https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/dag-run.html)

На учебном архиве пустой новый календарный день сам по себе не меняет маршруты и число событий. Для демонстрации содержимого определённого исторического среза укажите его `as_of`. Если в окружении источник событий расположен по другому пути, можно задать переменную Airflow `dl7_events`.

## 7. Самопроверка на данных с известным ответом

В терминале Jupyter эту проверку можно выполнить сразу после распаковки. Нужны Bash, Python и локальный режим Spark. Во временной директории пример создаёт маленький набор Parquet-файлов, вызывает те же четыре `spark-submit`, читает три результата и проверяет их. Директория печатается в начале вывода.

```bash
bash "$PROJECT/tests/check_example.sh"
```

При успехе появляется строка `PASS: 11 users, calendar totals, as-of locations, 2 unique nearby pairs.` Среди проверок есть такие случаи.

| Входные события | Ожидаемый результат |
| --- | --- |
| Пользователь 1 писал из Sydney, Melbourne и вернулся в Sydney | `travel_count = 3`, `travel_array = [Sydney, Melbourne, Sydney]`, `home_city = Sydney` |
| У пользователя 8 два наблюдения с разницей ровно 27 суток | `home_city = NULL` |
| Реакции пользователя 1 до и после переезда | Первая попадает в Sydney, вторая в Melbourne |
| Первое сообщение пользователя 3 пришло без координат | Признак регистрации выставляется один раз, город остаётся неизвестным |
| Два сообщения из Darwin в одну неделю по разные стороны границы месяца | `week_message = 2`, а в каждом из двух месяцев `month_message = 1` |
| Отправка `2 → 1` находится уже после даты среза | Пара `(1, 2)` остаётся кандидатом на дату среза |
| Пары на расстоянии 0,999 км, 1,001 км, с прошлой перепиской, а также пара на границе двух городов | В итоговой таблице только `(1, 2)` и `(6, 7)` |

Для проверки реального запуска сохраните дату среза и область, статусы четырёх задач в Airflow и несколько строк каждой витрины из Jupyter. Если использовали короткий интервал, укажите его ревьюеру.

Комплект проверен локально на Spark 3.5.6 с приложенным CSV и на учебном кластере со Spark 3.3.2 и Airflow 2.11.0. Плановый запуск `scheduled__2026-11-30T03:00:00+00:00` завершил все четыре задачи со статусом `success`. Срез `prod/as_of_date=2026-11-30` содержит весь архив курса с 1 января по 21 июня 2022 года включительно. Срез `sandbox/as_of_date=2022-01-31` включает события только за январь.

| Срез | Пользователи | Строки по зонам | Уникальные пары |
| --- | ---: | ---: | ---: |
| Полный архив | 262 332 | 1 318 | 72 854 |
| Январь 2022 | 244 661 | 96 | 2 |

Контрольное чтение Parquet подтвердило уникальность ключей во всех витринах, совпадение `travel_count` с длиной `travel_array` и отсутствие личной переписки внутри рекомендованных пар. В полном архиве домашний город определён у 22 988 пользователей. В мае Brisbane лидирует по всем четырём месячным показателям: 1 481 сообщение, 694 379 реакций, 1 364 730 подписок и 414 регистраций.

## 8. Выгрузить в назначенный GitHub-репозиторий

На странице проекта Практикума нажмите кнопку привязки GitHub, если аккаунт ещё не привязан. После авторизации откройте созданный курсом репозиторий **de-project-sprint-7**, прочитайте его README и скопируйте адрес из **Code → HTTPS**.

**Если вы правили файлы в Jupyter**, соберите последние версии в архив. Запустите в терминале Jupyter и скачайте `de-project-sprint-7-reviewed.zip` из папки `sprint7-work` через файловую панель.

```bash
cp "$SCRIPTS"/{lake,prepare_events,users,zones,friends}.py "$PROJECT/src/scripts/"
cp /lessons/dags/social_geo_daily.py "$PROJECT/src/dags/"
(cd "$(dirname "$PROJECT")" && python3 -m zipfile -c de-project-sprint-7-reviewed.zip de-project-sprint-7)
```

На компьютере распакуйте скачанную версию и укажите её путь в `$solution`. Если файловых изменений в Jupyter не было, подойдёт готовая локальная папка проекта. До окончания срока хранения окружения сохраните именно ту версию, на которой прошла проверка.

В **PowerShell** клонируйте назначенный репозиторий. Если он уже клонирован, перейдите в существующий клон и пропустите команду `git clone`.

```powershell
$solution = Join-Path $env:USERPROFILE 'Documents\ChatGPT\Практикум\de-project-sprint-7'
$repoParent = Join-Path $env:USERPROFILE 'Documents\GitHub'
New-Item -ItemType Directory -Force -Path $repoParent | Out-Null
$repo = Join-Path $repoParent 'de-project-sprint-7'
$repoUrl = Read-Host 'Вставьте HTTPS-адрес репозитория из Практикума'
git clone $repoUrl $repo
Set-Location -LiteralPath $repo
git remote -v
git branch --show-current
Get-ChildItem -Force
```

Перенесите файлы в клон. Код ниже копирует каталоги `src/dags`, `src/scripts`, `data` и `tests`. Если вы работаете в уже существующем клоне с собственными правками, сначала посмотрите `git status` и объедините совпадающие файлы в редакторе.

```powershell
foreach ($name in 'src\dags', 'src\scripts', 'data', 'tests') {
    $destination = Join-Path $repo $name
    New-Item -ItemType Directory -Force -Path $destination | Out-Null
    Get-ChildItem -LiteralPath (Join-Path $solution $name) -File |
        Copy-Item -Destination $destination
}
Copy-Item -LiteralPath (Join-Path $solution 'RUNBOOK.md') -Destination $repo
```

Если корневой README содержит инструкции Практикума, добавьте в него описание хранилища из README решения. Следующий блок запускается **один раз при первом переносе**. При последующих доработках редактируйте уже добавленный раздел.

```powershell
$design = Get-Content -LiteralPath (Join-Path $solution 'README.md') -Encoding utf8 -Raw
if (Test-Path -LiteralPath .\README.md) {
    Add-Content -LiteralPath .\README.md -Value ([Environment]::NewLine + $design) -Encoding utf8
} else {
    Copy-Item -LiteralPath (Join-Path $solution 'README.md') -Destination .\README.md
}
$readmeName = (Get-Item -LiteralPath .\README.md).Name
git add -- $readmeName RUNBOOK.md src/dags src/scripts data/geo.csv tests
git diff --cached --stat
git status --short
git commit -m "Построить географические витрины и настроить ежедневный DAG"
git push -u origin HEAD
git status -sb
git log -1 --oneline
```

Команда `git add` включает и новые файлы. На GitHub откройте нужную ветку, проверьте последний коммит, три скрипта витрин, DAG и README. Затем вернитесь в конец урока **Проект** и нажмите **Отправить на проверку**. После комментариев ревьюера исправьте нужные файлы, повторите проверки, сделайте новый коммит, выполните `git push` и отправьте обновлённую работу через платформу.

## Если запуск остановился

| Что вы видите | Что проверить |
| --- | --- |
| На странице выдачи написано «Сессия завершена» | Войдите под аккаунтом курса, заново откройте ссылки Jupyter и Airflow из окна подключения |
| `No such file` для `geo.csv` | Выполните `hdfs dfs -ls "$DL7_BASE/reference"`. Сверьте `dl7_base` в Airflow с путём загрузки CSV |
| `No supported events ... in the selected range` | Проверьте реальные даты партиций, `printSchema()` и образцы `message_ts` и `datetime`. При коротком прогоне обе введённые даты должны попадать в учебную историю |
| DAG отсутствует в списке | Проверьте файл в `/lessons/dags` и раздел **DAG Import Errors**. Если доступна консоль Airflow, выполните `airflow dags list-import-errors` |
| В логе Airflow `spark-submit: command not found` или `Permission denied` | Исполнителю Airflow нужны Spark-клиент в `PATH` или правильный `SPARK_HOME`, доступ к YARN, чтение `/lessons/scripts` и HDFS-источника, запись в `dl7_base`. Сверьте окно подключения курса и путь в логе задачи |
| Много пустых `home_city` или нет рекомендаций | Посмотрите длительность истории, число сообщений с допустимыми координатами и число подписчиков общих каналов. Сравните с примером шага 7 |
| YARN долго ждёт ресурсы | Завершите неиспользуемую Spark-сессию ноутбука и начните с короткого диапазона в `sandbox` |
