# Telegram X／Twitter 貼文媒體 Bot · v3.18.0

[中文](#中文) / [日本語](#日本語) / [English](#english)

Demo: [@TwitterPreviewerBot](https://t.me/TwitterPreviewerBot)

## 中文

不熟悉程式時，可把儲存庫連結和以下提示詞交給能讀檔、執行指令的 AI：

> 請先讀這個儲存庫的 README、VERSION、bot.py、video_downloader.py、config_cli.py、requirements.txt、deploy.sh、systemd 服務檔及測試，再帶我在自己的 Debian／Ubuntu 主機安裝目前 main 分支的程式。這個 Bot 用 Python、systemd、Telegram Bot API、gallery-dl／yt-dlp 和 Pillow 取得 X/Twitter 單篇貼文的文字與媒體。我不會寫程式，請解釋命令及預期結果，只問尚缺的主機登入方式、Bot Token、Telegram 用戶 ID 等必要資料，其餘使用文件預設。建立 Bot、登入授權、安全輸入 Token／Cookies 和確認 SSH 金鑰由我親自完成；不要讓我把憑證貼到聊天或 Git。先檢查既有服務與資料，未經確認不得覆寫、重啟或重設已有部署、Webhook、用戶資料或憑證。沿用現有程式，不改寫架構。最後檢查服務、/start、公開貼文及四種介面語言，帶我在 Telegram 確認收到文字與媒體；無法驗證的步驟請明說。

傳送單篇 X/Twitter 貼文網址，即可取得作者連結、文字、圖片與影片，也可內聯分享。所有用戶，包括所有者與管理員，都能在「Language」選擇简体中文、繁體中文、English、日本語。介面預設繁體中文（`zh`），不隨客戶端語言自動切換；指令選單與 Bot 簡介則配合客戶端語言。

已接收的貼文會在原訊息加上 👀，處理結束後移除；無法識別的一般內容標示 🤔，並保留文字提示。
輸入只採用第一個有效貼文網址，追蹤參數、媒體序號及後綴不會帶入處理或輸出。

私聊中的選單閒置 10 分鐘後，會連同開啟它的指令一起刪除；按按鈕會重新計時，等待輸入的提示被刪除後不再等待輸入。貼文內容、貼文連結、上傳的檔案、通知及群組內的選單都會保留。Bot 長時間停止時，Telegram 不允許刪除超過 48 小時的訊息，這些選單會留在聊天中。

「使用設定」的四個開關依序為推文連結、原檔輸出、NSFW 遮罩、節日彩蛋，預設開啟，按帳號保存，所有角色均可使用。最近更新顯示在同頁文字下方。關閉推文連結會隱藏預覽末尾的來源網址，作者名稱的超連結保留。來源標記為敏感的媒體預覽預設遮罩，固定加上 🙈；關閉遮罩不影響回應。FxTwitter 不提供時改由 vxTwitter 取得，只依 vxTwitter 的標記；它常不標示年齡限制貼文，這類貼文可能不會遮罩。這是來源標記，不是內容鑑定。Inline 的敏感內容在遮罩開啟時改用遮罩文字卡。

節日彩蛋只替換原訊息處理中的 👀，以 UTC 當天為準：元旦及西方復活節 🎉、萬聖夜 🎃、聖誕節 🎄。中文另保留農曆臘月三十及正月初一 🎉；沒有臘月三十的年份不以廿九代替。Telegram 的一般回應不支援彩蛋圖案，因此復活節使用 🎉。農曆由 `lunardate` 在本機換算，支援 1900–2099 年，超出範圍不套用農曆節日。

以下指令使用 main 的最新程式。GitHub 的「Latest Release」只代表最近一次正式發布，可能落後於 main；Release 說明與 tag 對應當時版本。

### 部署

需要 Debian／Ubuntu、systemd、git、Python 3.10+ 和 root 或 sudo 權限。主機須能連接 Telegram 與媒體來源。部署腳本會準備 Python 3.12 及缺少的 ffmpeg，在獨立環境測試後才切換；服務或設定檢查失敗會還原程式。Bot 採長輪詢（long polling），不需 Webhook 或開放入站埠。

先在 BotFather 建立 Bot。以下指令用於尚未安裝本 Bot 的主機，最後一步會在終端隱藏輸入 Token；不要把 Token 放進命令引數。

```sh
git clone https://github.com/kk311intl/telegram-x-tweet-bot.git
cd telegram-x-tweet-bot
sudo bash deploy.sh
sudo x-tweet-bot-config set-token
```

未設定 Token 時服務會等待。設定後向 Bot 傳送 `/id`，取得自己的用戶 ID，再執行：

```sh
sudo x-tweet-bot-config set-owner YOUR_TELEGRAM_USER_ID
sudo x-tweet-bot-config status
systemctl status x-tweet-telegram-bot.service --no-pager
```

其他管理命令都會重啟服務：`set-cookies <cookies.txt>` 匯入 Netscape 格式 Cookies（與 Bot 內匯入相同），`clear-cookies` 清除；`refresh-identity` 在 BotFather 修改使用者名稱後重新讀取；`new-claim-code` 產生並顯示新的認領碼，尚未設定所有者時，可在 Bot 私聊傳送 `/claim 認領碼` 成為所有者，代替 `set-owner`。

### 設定與使用

設定在 `/etc/x-tweet-telegram-bot.env`，僅 root 可讀；狀態在 `/var/lib/x-tweet-telegram-bot`。不要把這些檔案或其備份放進 Git。

修改額度初值、聯絡連結、時區與排程、媒體大小、佇列上限、暫存限制或 Inline 快取時間後，執行 `sudo x-tweet-bot-config reload`。Bot 會暫停接收，等已接收的工作完成後一起套用；設定無效則不套用，最多等待 10 分鐘。命令逾時或等待期間服務重啟時，結果未確認，不代表設定未套用；先確認服務再重試。Bot 內已儲存的預設額度仍優先，既有用戶額度不變。時區／換日調整不會重算歷史統計。Token、身份與並行數仍需重啟。熱載入只傳遞白名單設定，不讓 Bot 讀取 root 的環境檔。

| 設定 | 預設 | 用途 |
| --- | --- | --- |
| `BOT_TIMEZONE` | UTC | 每日額度與簡報使用的 IANA 時區。 |
| `DAILY_RESET_HOUR` | 0 | 該時區每日換日的整點，0–23。 |
| `DAILY_REPORT_HOUR` | 0 | 向所有者發送用量與待審申請簡報的整點，0–23。 |
| `DEFAULT_DAILY_LIMIT` | 50 | 新授權普通用戶額度，1–100000；Bot 內設定優先，不批次改現有額度。 |
| `OWNER_CONTACT_URL` | 空白 | 使用設定頁的「問題反饋」按鈕連結，例如 https://t.me/YOUR_USERNAME；空白則不顯示。 |
| `WORKER_COUNT` | 2 | 貼文並行數，1–8。 |
| `MAX_USER_PENDING` | 3 | 每位用戶最多同時處理或排隊的貼文數，1–100；相同貼文尚未完成時不重複接收或扣額度。 |
| `MEDIA_FETCH_SECONDS` | 240 | 抓取媒體與切換來源共用的秒數，60–900；不包含排隊與 Telegram 發送。 |
| `MIN_FREE_DISK_BYTES` | 1073741824 | 可用空間低於 1 GiB 時不接受新下載。 |
| `TEMP_SOFT_LIMIT_BYTES` | 1073741824 | 媒體暫存達到 1 GiB 時不接受新下載；非硬配額。 |
| `TEMP_RETENTION_HOURS` | 24 | 清理過期且未使用的媒體暫存；啟動時及每小時檢查。 |
| `MAX_QUEUE` | 12 | 所有用戶合計排隊中的貼文上限，1–100；額滿時提示稍後再試。 |
| `MAX_MEDIA_BYTES` | 50000000 | 單張圖片等非影片媒體的下載上限，1 MiB–50 MB。 |
| `MAX_VIDEO_BYTES` | 50000000 | 單支影片的下載上限，1 MiB–50 MB（Telegram 的上限）。 |
| `MAX_TOTAL_BYTES` | 167772160 | 單篇貼文全部媒體合計上限（160 MiB），1–500 MiB。 |
| `INLINE_CACHE_SECONDS` | 60 | Inline 結果的快取秒數，0–3600；0 為不快取。 |
| `INLINE_WORKER_COUNT` | 2 | Inline 查詢並行數，1–4；修改後須重啟。 |
| `INLINE_MAX_PENDING` | 4 | 同時處理及等待中的 Inline 查詢上限，1–32，不低於並行數；修改後須重啟。 |
| `LOG_LEVEL` | INFO | 日誌等級（如 `DEBUG`、`WARNING`）；修改後須重啟。 |

簡報與換日設為同一時刻時，統計剛結束的完整額度日；否則顯示發送當下的用量。例如兩者都設為 0，就會在午夜推送前一天的完整統計。用量按扣除額度的次數計算，不等於成功傳送次數。其他上限與設定範圍見 `bot.py`，依賴版本見 `requirements.txt`。

管理操作在 Bot 私聊進行：輸入用戶 ID 查詢詳情，或輸入 `ID 額度` 並確認修改。`-1` 為封鎖，`0` 為未授權的初始化狀態，正數為每日額度。只有所有者能授予不限額的管理員權限，也只有所有者能使用高級選項與用戶控制。輸入 `/cancel` 可取消。

「預設額度」只影響之後新授權的普通用戶。「批量修改」輸入 `A B`（例如 `50 100`），確認後將現有額度為 A 的已授權普通用戶改為 B，不改預設額度或當日用量。A、B 須為不同的 1–100000 整數；初始化、待審、封鎖、所有者及管理員不參與。列表以 CNS／CNT／JA／EN 顯示語言，完整用戶資料可用 ID 查詢。

內聯分享須在 BotFather 開啟 Inline Mode。Cookies 可由所有者匯入，普通用戶是否使用則由所有者開關控制。只在需要時匯入，建議使用獨立帳號；Cookies 是登入憑證，不要提交或轉傳。

圖片向 X 請求原圖尺寸（`orig`），不以縮圖替代原檔；原圖並非一定有 4K。影片從高畫質開始，超過下載上限就清除暫存並嘗試下一級，匿名來源與混合貼文亦同；不重新壓縮。圖片另附原檔；影片預覽本身就是原始檔案，不再以檔案重傳一次（預覽傳送失敗時才改以檔案送出）。圖片預覽最長邊縮至 2560 像素，與 Telegram 保存照片的上限一致；原圖以檔案原樣送出。影片仍受 Telegram 的 50 MB 上限限制。長文會節錄並保留原文連結，不繼續取得引用貼文。來源不可用或所有版本均超限時，可能只能取得部分內容。

每篇貼文最多處理 20 項媒體。Telegram 相簿每組最多 10 項，超出的媒體按原順序另發，貼文文字只放在第一組。啟用原檔輸出時，附件也按相同上限分批。X/Twitter 的 GIF 維持來源 MP4，不轉為 `.gif`。

單次網路操作最多 60 秒，包含 DNS 與 TLS 建連；上傳到 Telegram 另按檔案大小延長，最多 300 秒。逾時會停止整個任務並清理暫存，不繼續重送媒體。各來源與畫質退避共用 `MEDIA_FETCH_SECONDS`，預設 240 秒，不會換來源就重新計時。來源順序可對應時，部分失敗的媒體最多補抓一次並保留原順序。錯誤通知最多嘗試 5 秒，Telegram 完全不通時可能無法送達。多次正常傳輸合計可超過一分鐘。同一篇完整送達的貼文在 6 小時內再次請求時，直接重用 Telegram 已保存的檔案，不重新下載或上傳；重用失敗會改回正常取得。此紀錄只在記憶體中，重啟後清空。

分批送達後逐批記錄進度。重啟時，已送達的批次內容一致才續發剩餘批次，不再扣額度；內容不同時停止該階段並提示。Telegram 未回傳確認或尚未存盤便中斷時，仍可能重複。啟動先恢復接收，再於背景同步選單與描述；部署須確認工作線程及首次輪詢成功後才完成切換。

用量總覽提供今日、7 日及 30 日統計，按設定的換日時間計算並包含今天；活躍人數跨日去重。每日用量保留 30 天，歷史不足時只計算已記錄的用量。

啟動後及每 24 小時，Bot 會用 `getChat` 檢查名單中的帳號，並移除已註銷者的用戶資料與待審申請；額度為 0、不在待審，且最後出現與額度變更都超過 7 天的初始化用戶也會一併移除，再次使用時會重新建立。重啟不會提早重新檢查。所有者、管理員、已封鎖及仍有任務的用戶不移除；已有額度的用戶即使查不到、久未使用或封鎖了 Bot 也會保留。任何一次查詢因網路或 Telegram 異常失敗時，該輪不移除任何人，一小時後重試。

「運行狀態」顯示 Bot 與下載器最近 24 小時的流量，按分鐘估算，重啟後保留。紀錄不足 24 小時會註明；無法取得時不會用整臺主機的流量代替。此功能需要 systemd 的 `IPAccounting=yes`。

### 維護與驗證

更新前先備份設定與狀態，確認工作目錄沒有未保存的修改，再於原儲存庫目錄更新 main：

```sh
git switch main
git pull --ff-only
sudo bash deploy.sh
```

部署先測試候選版本並建立程式還原副本，再等目前工作完成才重啟，保留設定與用戶資料；等待逾時取消更新並恢復接收，切換失敗會回滾程式。這是短暫停機更新，不是程式碼原地熱替換。維護時可用 `sudo x-tweet-bot-config drain` 暫停接收，最多等待工作完成 10 分鐘，成功後保留 120 秒交接期，再自動恢復接收。`sudo x-tweet-bot-config resume` 可提早恢復，也可取消手動等待中的請求；部署期間會鎖定控制操作，不允許另一個 `reload`／`resume` 打斷切換。Git 無法直接更新時先處理分歧，不重設本機修改。版本號相同但檔案不同時，部署腳本會拒絕更新；先核對來源，不強行覆蓋。

檢查服務與日誌可用 `systemctl status x-tweet-telegram-bot.service` 及 `sudo journalctl -u x-tweet-telegram-bot.service -n 50 --no-pager`。分享日誌前先遮蔽私人內容。

本儲存庫不含異機備份系統。`export-access` 可不停機匯出權限與預設額度，不含姓名、語言、用量或憑證。`import-access` 只允許在服務完全停止（`inactive` 或 `failed`，且 `MainPID=0`）時匯入，不覆蓋較新資料。

完整復原還需要環境設定與狀態目錄的備份，內容須來自同一時間點，並保留原檔所有權與權限。不要直接覆寫運行中的資料。程式不會為騰出磁碟空間自動刪除憑證、用戶資料或損壞後保留的復原檔；用戶資料只按上述每日檢查移除。

安裝 `requirements.txt` 中的依賴後，可執行 `python3 -m unittest -q test_bot.py`；測試使用暫存狀態目錄，不會讀寫同一主機上已安裝服務的資料。部署後先檢查服務與狀態，再測試下載；第二行請換成真實公開且含文字與媒體的貼文網址：

```sh
sudo /opt/x-tweet-telegram-bot/verify_deploy.sh
sudo env TEST_URL='https://x.com/example/status/123456789' /opt/x-tweet-telegram-bot/verify_deploy.sh
```

下載測試不使用 Cookies、不發送 Telegram 訊息，結束後會清除暫存。最後仍須在 Telegram 確認文字與媒體接收。

Bot 原始碼 © 2026 kk311intl，採 [GPL-3.0-only](LICENSE)；獨立下載器 `video_downloader.py` 採 [GPL-2.0-or-later](LICENSE.downloader)，與 Bot 透過子程序溝通。依賴沿用各自的上游授權；再分發含依賴的執行包時，須另行確認其授權要求。

## 日本語

プログラミングに慣れていない場合は、ファイルを読んでコマンドを実行できる AI にリポジトリのリンクと次の指示を渡せます。

> まず README、VERSION、bot.py、video_downloader.py、config_cli.py、requirements.txt、deploy.sh、systemd のサービスファイル、テストを読んで、現在の main ブランチを私の Debian／Ubuntu サーバーに導入する手順を案内してください。この Bot は Python、systemd、Telegram Bot API、gallery-dl／yt-dlp、Pillow で X/Twitter の単一投稿から本文とメディアを取得します。私はコードを書けないので、コマンドの意味と期待する結果を説明してください。接続方法、Bot Token、Telegram ユーザー ID など、足りない情報だけを尋ね、ほかは文書の初期値を使ってください。Bot の作成、ログイン承認、Token／Cookies の安全な入力、SSH 鍵の確認は私が行います。認証情報をチャットや Git に貼らせないでください。既存のサービスとデータを確認し、承認なしに既存環境を上書き・再起動したり、Webhook・ユーザーデータ・認証情報を初期化したりしないでください。今の構成を使い、作り直さないでください。最後にサービス、/start、公開投稿、4言語の画面を確認し、私が Telegram で本文とメディアの受信を確かめられるよう案内してください。未確認の作業は明示してください。

X/Twitter の単一投稿の URL を送ると、投稿者へのリンク、本文、画像、動画を取得できます。インライン共有にも対応しています。所有者や管理者を含む全ユーザーが「Language」で简体中文・繁體中文・English・日本語を選べます。画面の初期言語は繁體中文（`zh`）で、端末の言語に合わせて自動変更されません。コマンドメニューと Bot の紹介文は端末の言語に対応します。

受け付けた投稿のメッセージに 👀 を付け、処理が終わると外します。通常の入力で内容を認識できない場合は 🤔 を付け、案内文も返信します。
最初の有効な投稿URLだけを使い、追跡パラメーターやメディア番号などの後続部分は処理・出力に含めません。

個別チャットのメニューは、10分間使わないと、開いたときのコマンドと一緒に削除されます。ボタンを押すと時間を計り直します。入力待ちの案内が削除されると、入力待ちも終了します。投稿の内容、投稿のリンク、アップロードしたファイル、通知、グループ内のメニューは残します。Telegram では48時間を過ぎたメッセージを削除できないため、Bot が長時間停止していた場合、その間のメニューはチャットに残ることがあります。

「利用設定」の4つのスイッチは、投稿リンク・元ファイル・NSFW ぼかし・季節のリアクションの順に並びます。既定はオンで、所有者・管理者を含めアカウントごとに保存します。最近の更新は同じ画面の本文下部に表示します。投稿リンクをオフにするとプレビュー末尾の投稿URLを隠し、投稿者名のリンクは残します。配信元がセンシティブとしたプレビューは既定でぼかし、常に 🙈 を付けます。ぼかしをオフにしてもリアクションは付きます。FxTwitter が返さない投稿は vxTwitter から取得し、その表示だけに従います。vxTwitter は年齢制限付きの投稿を示さないことが多く、ぼかされない場合があります。内容の独自判定はしません。インライン共有では、ぼかしがオンのセンシティブな投稿は隠した本文のカードにします。

季節のリアクションは処理中の元メッセージの 👀 だけを置き換えます。UTC の当日限定で、元日と西方教会の復活祭は 🎉、ハロウィーンは 🎃、クリスマスは 🎄。中国語のみ旧暦12月30日と1月1日も 🎉 にします。12月30日がない年は29日で代用しません。Telegram の通常リアクションでは卵が使えないため、復活祭は 🎉 にしています。旧暦は `lunardate` でローカル計算し、対応範囲の1900～2099年以外では旧暦の行事を適用しません。

### 導入

Debian／Ubuntu、systemd、git、Python 3.10+、root または sudo 権限が必要です。サーバーから Telegram とメディア配信元に接続できる必要があります。導入スクリプトは Python 3.12 と不足している ffmpeg を用意し、別の環境でテストしてから切り替えます。サービスや設定の確認に失敗した場合はプログラムを元に戻します。ロングポーリングを使うため、Webhook や受信ポートの開放は不要です。

先に BotFather で Bot を作成します。次のコマンドは、この Bot をまだ導入していないサーバーで実行してください。最後に Token を入力しますが、画面には表示されません。Token をコマンド引数に含めないでください。

以下の手順は main の最新コードを使います。GitHub の「Latest Release」は直近の正式リリースで、main より古い場合があります。リリース説明とタグは公開時点の内容を示します。

```sh
git clone https://github.com/kk311intl/telegram-x-tweet-bot.git
cd telegram-x-tweet-bot
sudo bash deploy.sh
sudo x-tweet-bot-config set-token
```

Token が未設定の間はサービスが待機します。設定後、Bot に `/id` を送って自分のユーザー ID を確認し、次を実行します。

```sh
sudo x-tweet-bot-config set-owner YOUR_TELEGRAM_USER_ID
sudo x-tweet-bot-config status
systemctl status x-tweet-telegram-bot.service --no-pager
```

ほかの管理コマンドはいずれもサービスを再起動します。`set-cookies <cookies.txt>` は Netscape 形式の Cookies を取り込み（Bot 内の取り込みと同じ）、`clear-cookies` は削除します。`refresh-identity` は BotFather でユーザー名を変えた後に読み直します。`new-claim-code` は新しい登録コードを作成して表示します。所有者が未設定なら、Bot との個別チャットで `/claim 登録コード` を送ると `set-owner` の代わりに所有者になれます。

### 設定と利用

設定ファイルは `/etc/x-tweet-telegram-bot.env` にあり、root のみ読み取れます。状態データは `/var/lib/x-tweet-telegram-bot` に保存されます。これらのファイルやバックアップを Git に入れないでください。

初期上限、問い合わせ先、タイムゾーン・時刻、メディアサイズ、キュー上限、一時ファイル制限、Inline キャッシュ時間を変更したら `sudo x-tweet-bot-config reload` を実行します。受付を一時停止し、受付済みの処理が終わってから一括適用します。不正な設定は適用せず、待機は最大10分です。時間切れや待機中のサービス再起動では結果を確認できず、未適用とは限りません。サービスを確認してから再試行してください。Bot 内で保存した既定上限が優先され、既存ユーザーの上限は変わりません。タイムゾーン・日付切替の変更で過去の統計は再計算しません。Token、識別情報、並列数は再起動が必要です。許可した設定だけを渡し、Bot に root の環境ファイルは読ませません。

| 設定 | 初期値 | 用途 |
| --- | --- | --- |
| `BOT_TIMEZONE` | UTC | 日次上限・レポート用の IANA タイムゾーン。 |
| `DAILY_RESET_HOUR` | 0 | 利用日の切り替え時刻、現地の 0–23 時。 |
| `DAILY_REPORT_HOUR` | 0 | 所有者に使用量と審査待ち申請のレポートを送る時刻、0–23 時。 |
| `DEFAULT_DAILY_LIMIT` | 50 | 新規承認ユーザーの上限、1–100000。Bot 内の設定が優先し、既存の上限は変えません。 |
| `OWNER_CONTACT_URL` | 空欄 | 利用設定ページの「問い合わせ」ボタンのリンク。例：https://t.me/YOUR_USERNAME。空欄なら非表示。 |
| `WORKER_COUNT` | 2 | 投稿処理の並列数、1–8。 |
| `MAX_USER_PENDING` | 3 | 1人あたりの処理中・待機中の投稿数、1–100。同じ投稿の処理が終わるまでは重複受付・課金しません。 |
| `MEDIA_FETCH_SECONDS` | 240 | メディア取得と配信元切り替えで共有する秒数、60–900。待機列と Telegram への送信は含みません。 |
| `MIN_FREE_DISK_BYTES` | 1073741824 | 空き容量が 1 GiB 未満なら新規ダウンロードを停止。 |
| `TEMP_SOFT_LIMIT_BYTES` | 1073741824 | メディア一時ファイルが 1 GiB に達したら受付停止。ハード上限ではありません。 |
| `TEMP_RETENTION_HOURS` | 24 | 未使用の古いメディア一時ファイルを起動時と1時間ごとに確認・削除。 |
| `MAX_QUEUE` | 12 | 全ユーザー合計の待機中の投稿数の上限、1–100。満杯のときは後で再試行するよう案内します。 |
| `MAX_MEDIA_BYTES` | 50000000 | 画像など動画以外のメディア1件のダウンロード上限、1 MiB–50 MB。 |
| `MAX_VIDEO_BYTES` | 50000000 | 動画1件のダウンロード上限、1 MiB–50 MB（Telegram の上限）。 |
| `MAX_TOTAL_BYTES` | 167772160 | 1投稿の全メディア合計の上限（160 MiB）、1–500 MiB。 |
| `INLINE_CACHE_SECONDS` | 60 | インライン結果のキャッシュ秒数、0–3600。0 でキャッシュしません。 |
| `INLINE_WORKER_COUNT` | 2 | インライン処理の並列数、1–4。変更後は再起動が必要。 |
| `INLINE_MAX_PENDING` | 4 | 処理中と待機中のインライン要求の上限、1–32。並列数を下回りません。変更後は再起動が必要。 |
| `LOG_LEVEL` | INFO | ログレベル（`DEBUG`、`WARNING` など）。変更後は再起動が必要。 |

レポートと利用日の切り替えを同じ時刻にすると、終了した1日分の使用量を報告します。それ以外は送信時点の使用量です。両方を 0 にすると、午前0時に前日分を報告します。使用量は上限から差し引いた回数で、送信成功数ではありません。その他の上限と設定範囲は `bot.py`、依存パッケージのバージョンは `requirements.txt` を参照してください。

管理操作は Bot との個別チャットで行います。ユーザー ID を入力すると詳細を表示し、`ID 上限値` を入力すると確認後に変更します。`-1` はブロック、`0` は未承認の初期状態、正の数は1日の上限です。無制限の管理者権限の付与、詳細設定、ユーザー制御は所有者専用です。入力は `/cancel` で中止できます。

「標準上限」は今後承認する一般ユーザーだけに適用されます。「一括変更」では `A B`（例：`50 100`）を入力し、確認後に上限が A の承認済み一般ユーザーを B に変更します。標準上限や本日の使用量は変わりません。A と B は異なる 1–100000 の整数で、初期状態・審査待ち・ブロック・所有者・管理者は対象外です。一覧では CNS／CNT／JA／EN で言語を表示し、詳しいユーザー情報は ID で検索できます。

インライン共有には BotFather で Inline Mode を有効にしてください。Cookies は所有者が取り込み、一般ユーザーに使わせるかどうかも所有者が設定します。必要な場合だけ取り込み、専用アカウントの使用をお勧めします。Cookies はログインの認証情報なので、Git に入れたり他人に転送したりしないでください。

画像は X の原寸版（`orig`）を要求し、縮小版で代用しません。必ずしも4Kではありません。動画は高画質から試し、容量制限を超えると一時ファイルを削除して次の画質に下げます。匿名取得や画像との混在でも同様で、再圧縮はしません。画像には元ファイルを添付します。動画のプレビューはそのまま元ファイルなので、ファイルとして再送しません（プレビューの送信に失敗した場合のみファイルで送ります）。画像プレビューは Telegram が保存する写真の上限に合わせて長辺2560ピクセルまで縮小し、原寸画像はファイルとしてそのまま送ります。動画には Telegram の 50 MB 上限が適用されます。長文は原文リンクを残して抜粋し、引用先までは取得しません。配信元が利用できない場合や全画質が上限を超える場合は、一部しか取得できないことがあります。

1 件の投稿につき最大 20 点のメディアを処理します。Telegram のアルバムは 1 組につき最大 10 点です。残りは元の順序で続けて送り、投稿本文は最初の組だけに付きます。元ファイルも同じ上限で分割します。X/Twitter の GIF は元の MP4 のまま送信し、`.gif` には変換しません。

DNS・TLS接続を含む各通信は最大60秒です。Telegram へのアップロードはファイルサイズに応じて最大300秒まで延長します。時間切れで投稿処理を中止し、一時ファイルを削除します。配信元や画質を切り替えても `MEDIA_FETCH_SECONDS`（初期値240秒）の残り時間を共有します。元の順序を特定できる場合は取得できなかったメディアだけを1回補完します。エラー通知は最大5秒だけ試み、Telegram に接続できない場合は届かないことがあります。正常な通信の合計が1分を超えることはあります。すべて届いた投稿を6時間以内に再度リクエストした場合は、Telegram に保存済みのファイルを再利用し、再ダウンロードや再アップロードをしません。再利用に失敗すると通常の取得に戻ります。この記録はメモリ上だけにあり、再起動で消えます。

分割送信はグループごとに送信確認を保存します。再起動後は確認済みの内容が一致する場合だけ残りを送り、利用回数は再加算しません。一致しなければその段階を中止して通知します。Telegram の応答前や保存前に中断した場合は重複する可能性があります。起動時は先に受付を再開し、メニューと説明を背景で同期します。更新は処理スレッドの起動と最初のポーリング成功を確認してから確定します。

利用状況には本日・7日間・30日間の統計を表示します。設定した日付の切り替え時刻を基準に本日を含め、利用者は期間内で重複して数えません。日別使用量は30日分を保存し、履歴が足りない場合は記録済みの使用量のみを集計します。

起動後と24時間ごとに、Bot は `getChat` で一覧のアカウントを確認し、削除済みアカウントのユーザーデータと審査待ちの申請を削除します。上限が0で審査待ちではなく、最後の利用と上限の変更からいずれも7日を超えた初期状態のユーザーも削除し、再び利用したときに作り直します。再起動しても次の確認は早まりません。所有者、管理者、ブロック中のユーザー、処理が残っているユーザーは対象外です。上限が設定されたユーザーは、見つからない場合、長期間使っていない場合、Bot をブロックした場合でも残します。ネットワークや Telegram の異常で一件でも確認に失敗した場合、その回は誰も削除せず、1時間後に再試行します。

「稼働状況」の通信量は Bot とダウンローダーの直近24時間分を、分単位で概算したものです。再起動後も記録を保持し、24時間分に満たない場合はその旨を表示します。取得できない場合にサーバー全体の通信量で代用することはありません。systemd の `IPAccounting=yes` が必要です。

### 保守と検証

更新前に設定と状態データをバックアップし、作業ディレクトリに未保存の変更がないことを確認してから、元のリポジトリで main を更新します。

```sh
git switch main
git pull --ff-only
sudo bash deploy.sh
```

更新は候補版をテストしてプログラムの復元用コピーを作り、受付済みの処理が完了してから再起動します。設定とユーザーデータは保持します。待機が時間切れになれば更新を中止して受付を再開し、切替に失敗すればプログラムを戻します。短い停止を伴う更新であり、実行中のコードの置換ではありません。保守時は `sudo x-tweet-bot-config drain` で受付を止め、処理の完了を最大10分待ちます。成功後は切替用に120秒間停止を保ち、その後は自動再開します。`sudo x-tweet-bot-config resume` で早めに再開したり、手動で開始した待機中の要求を取り消したりできます。デプロイ中は排他ロックにより、別の `reload`／`resume` が切替に割り込むことを防ぎます。Git で更新できない場合は、ローカル変更をリセットせずに差分を確認してください。同じバージョンでファイルが異なると導入は拒否されます。

サービスとログは `systemctl status x-tweet-telegram-bot.service` と `sudo journalctl -u x-tweet-telegram-bot.service -n 50 --no-pager` で確認できます。ログを共有する前に個人情報や認証情報を伏せてください。

このリポジトリには、別サーバーへのバックアップ機能は含まれていません。`export-access` は稼働中でも権限と標準上限を出力できますが、名前・言語・使用量・認証情報は含みません。`import-access` はサービスが完全に停止している場合（`inactive` または `failed` で `MainPID=0`）だけ利用でき、新しいデータは上書きしません。

完全な復元には、同じ時点の設定ファイルと状態データのバックアップが必要です。元のファイル所有者と権限も保持してください。稼働中のデータを直接置き換えないでください。容量確保のために認証情報、ユーザーデータ、破損後に残した復旧ファイルを自動削除することはありません。ユーザーデータを削除するのは、前述の毎日の確認だけです。

`requirements.txt` の依存パッケージをインストールすると、`python3 -m unittest -q test_bot.py` を実行できます。テストは一時的な状態ディレクトリを使い、同じホストに導入済みのサービスのデータには触れません。導入後はサービスと状態を確認してから、ダウンロードを試します。2行目の URL は本文とメディアを含む実際の公開投稿に置き換えてください。

```sh
sudo /opt/x-tweet-telegram-bot/verify_deploy.sh
sudo env TEST_URL='https://x.com/example/status/123456789' /opt/x-tweet-telegram-bot/verify_deploy.sh
```

ダウンロードの確認には Cookies を使わず、Telegram にメッセージも送りません。一時ファイルは終了後に削除されます。最後に Telegram で本文とメディアの受信を確認してください。

Bot のソースコード © 2026 kk311intl は [GPL-3.0-only](LICENSE) です。独立したダウンローダー `video_downloader.py` は [GPL-2.0-or-later](LICENSE.downloader) で、Bot から子プロセスとして実行します。依存パッケージはそれぞれ元のライセンスに従います。同梱して再配布する場合は、それらの要件も確認してください。

## English

If you do not write code, give the repository link and this prompt to an AI that can read files and run commands:

> First read the README, VERSION, bot.py, video_downloader.py, config_cli.py, requirements.txt, deploy.sh, systemd service file and tests, then walk me through installing the current main branch on my Debian/Ubuntu server. This bot uses Python, systemd, the Telegram Bot API, gallery-dl/yt-dlp and Pillow to retrieve text and media from a single X/Twitter post. I do not write code, so explain the commands and expected results. Ask only for missing server access, the bot token, my Telegram user ID or other required information; use the documented defaults otherwise. I will create the bot, approve logins, enter tokens/cookies securely and confirm SSH keys myself. Do not ask me to paste credentials into chat or Git. Check existing services and data first; do not overwrite, restart or reset an existing deployment, webhook, user data or credentials without approval. Use the project as it is, without redesigning it. Check the service, /start, a public post and all four interface languages, and guide me through confirming text and media reception in Telegram. Say clearly when a step could not be verified.

Send a single X/Twitter post URL to receive a link to its author, text, images and videos. Inline sharing is also supported. All users, including the owner and administrators, can choose 简体中文, 繁體中文, English or 日本語 in Language. The interface defaults to Traditional Chinese (`zh`) and does not switch with the client's language. Command menus and the bot's profile follow the client's language.

Accepted posts get a 👀 reaction on the original message, removed when processing ends. Unrecognized ordinary input gets a 🤔 reaction as well as a text prompt.
Only the first valid post URL is used; tracking parameters, media indexes and other suffixes are discarded before processing or output.

A menu left unused for 10 minutes in a private chat is deleted along with the command that opened it. Pressing a button restarts the countdown, and deleting a prompt also stops waiting for its input. Post content, post links, uploaded files, notices and menus in groups stay. Telegram does not allow deleting messages older than 48 hours, so menus can remain in the chat if the bot was stopped for that long.

Usage settings has four toggles, ordered as post links, original files, NSFW spoilers and holiday reactions. All default to on and are saved per account, including owners and administrators. What's new appears below the instructions on the same page. Turning post links off hides the trailing source URL in previews while keeping the author's name linked. Previews flagged as sensitive by the source are covered by default and always get 🙈, even with spoilers off. Posts that FxTwitter withholds come from vxTwitter and follow only its flag, which often misses age-restricted posts, so they may not be covered. This uses source flags rather than independent content classification. With spoilers enabled, sensitive inline results use a covered text card.

Holiday reactions replace only the processing 👀 on the original message, for that UTC calendar day: New Year's Day and Western Easter 🎉, Halloween 🎃, and Christmas 🎄. Chinese also gets 🎉 on lunar month 12, day 30, and lunar New Year's Day. When month 12 has only 29 days, the 29th is not substituted. Telegram's standard reactions have no egg emoji, so Easter uses 🎉. `lunardate` calculates lunar dates locally for 1900–2099; lunar holidays are skipped outside that range.

### Deploy

You need Debian/Ubuntu, systemd, git, Python 3.10+ and root or sudo access. The server must be able to connect to Telegram and the media sources. The deployment script prepares Python 3.12 and any missing ffmpeg installation, tests in a separate environment before switching, and restores the previous code if service or configuration checks fail. The bot uses long polling, so no webhook or inbound port is needed.

Create the bot in BotFather first. Run these commands on a server where this bot is not already installed. The last command prompts for the token without showing it on screen; never put it in command arguments.

The commands below use the latest code on main. GitHub's Latest Release is the most recent formal release and may lag behind main; its notes and tag describe that release's snapshot.

```sh
git clone https://github.com/kk311intl/telegram-x-tweet-bot.git
cd telegram-x-tweet-bot
sudo bash deploy.sh
sudo x-tweet-bot-config set-token
```

The service waits until a token is configured. Then send `/id` to the bot to find your user ID and run:

```sh
sudo x-tweet-bot-config set-owner YOUR_TELEGRAM_USER_ID
sudo x-tweet-bot-config status
systemctl status x-tweet-telegram-bot.service --no-pager
```

The other management commands all restart the service: `set-cookies <cookies.txt>` imports Netscape-format Cookies (the same as importing in the bot) and `clear-cookies` removes them; `refresh-identity` re-reads the bot username after changing it in BotFather; `new-claim-code` creates and prints a new claim code. While no owner is set, sending `/claim CODE` in a private chat with the bot makes you the owner, instead of `set-owner`.

### Configure and use

Settings are in `/etc/x-tweet-telegram-bot.env`, readable only by root. State is stored in `/var/lib/x-tweet-telegram-bot`. Do not put these files or their backups in Git.

After changing the initial quota, contact URL, timezone/schedule, media sizes, queue limit, temporary-file limits or Inline cache lifetime, run `sudo x-tweet-bot-config reload`. Intake pauses until accepted jobs finish, then settings apply together. Invalid settings are rejected; waiting is limited to 10 minutes. A timeout or service restart while waiting leaves the outcome unconfirmed, not necessarily unchanged; check the service before retrying. The saved in-bot quota default still takes priority, and existing quotas stay unchanged. Timezone/day-boundary changes do not recalculate historical statistics. Tokens, identity and worker counts still require a restart. Only allowlisted settings are passed to the bot; it cannot read root's environment file.

| Setting | Default | Purpose |
| --- | --- | --- |
| `BOT_TIMEZONE` | UTC | IANA time zone for daily limits and reports. |
| `DAILY_RESET_HOUR` | 0 | Local hour when the usage day rolls over, 0–23. |
| `DAILY_REPORT_HOUR` | 0 | Local hour for sending the owner a report of usage and pending requests, 0–23. |
| `DEFAULT_DAILY_LIMIT` | 50 | Quota for newly approved regular users, 1–100000; the in-bot default takes priority and existing quotas stay unchanged. |
| `OWNER_CONTACT_URL` | empty | Usage settings Feedback button URL, e.g. https://t.me/YOUR_USERNAME; omitted when empty. |
| `WORKER_COUNT` | 2 | Concurrent post jobs, 1–8. |
| `MAX_USER_PENDING` | 3 | Queued and running posts per user, 1–100. A post already in progress is not accepted or charged again. |
| `MEDIA_FETCH_SECONDS` | 240 | Seconds shared by media fetching and source changes, 60–900; excludes queue time and Telegram sends. |
| `MIN_FREE_DISK_BYTES` | 1073741824 | Stop accepting downloads below 1 GiB free. |
| `TEMP_SOFT_LIMIT_BYTES` | 1073741824 | Stop accepting downloads at 1 GiB of media temporary files; not a hard quota. |
| `TEMP_RETENTION_HOURS` | 24 | Check and remove expired, unused media temporary files at startup and hourly. |
| `MAX_QUEUE` | 12 | Maximum posts waiting in the queue across all users, 1–100; when full, users are asked to try again later. |
| `MAX_MEDIA_BYTES` | 50000000 | Download limit for each non-video item such as a photo, 1 MiB–50 MB. |
| `MAX_VIDEO_BYTES` | 50000000 | Download limit for each video, 1 MiB–50 MB (Telegram's limit). |
| `MAX_TOTAL_BYTES` | 167772160 | Combined limit for all media in one post (160 MiB), 1–500 MiB. |
| `INLINE_CACHE_SECONDS` | 60 | Seconds inline results are cached, 0–3600; 0 disables caching. |
| `INLINE_WORKER_COUNT` | 2 | Parallel inline queries, 1–4. Restart after changing. |
| `INLINE_MAX_PENDING` | 4 | Maximum inline queries running or waiting, 1–32, never below the parallel count. Restart after changing. |
| `LOG_LEVEL` | INFO | Log level, such as `DEBUG` or `WARNING`. Restart after changing. |

When the report and reset hours match, the report covers the completed usage day. Otherwise it shows usage at send time. Set both to 0 to report the full previous day at midnight. Usage counts quota deductions, not successful deliveries. See `bot.py` for other limits and configuration ranges, and `requirements.txt` for dependency versions.

Manage users in a private chat with the bot. Enter a user ID to view details, or `ID quota` to change access after confirmation. `-1` blocks the user, `0` means initialized but unapproved, and positive numbers set the daily quota. Granting unlimited administrator access, Advanced settings and User controls are owner-only. Enter `/cancel` to cancel input.

Default limit applies only to regular users approved afterwards. In Bulk change, enter `A B` (e.g. `50 100`) and confirm to change approved regular users whose quota is A to B. The default and today's usage stay unchanged. A and B must be different integers from 1 to 100000; initialized, pending, blocked, owner and administrator accounts are excluded. The list shows languages as CNS/CNT/JA/EN; search by ID for full user details.

Enable Inline Mode in BotFather for inline sharing. The owner can import cookies and control whether regular users may use them. Import them only when needed, preferably from a dedicated account. Cookies are login credentials: do not commit them or share them with others.

Photos request X's original-size variant (`orig`), not a thumbnail substitute; this does not always mean 4K. Videos start at high quality. If a download exceeds the limit, its temporary files are removed before trying the next quality, including anonymous sources and mixed-media posts. Videos are not re-encoded. Photos come with their original files. A video preview already is the original file, so videos are not sent again as files unless the preview itself fails. Photo previews are scaled to at most 2560 pixels on the long side, matching what Telegram stores for photos; originals are sent unchanged as files. Videos remain subject to Telegram's 50 MB limit. Long text is excerpted with a source link, and quoted posts are not retrieved. Unavailable sources or variants that all exceed the limit may prevent complete retrieval.

Up to 20 media items are processed per post. Telegram albums hold up to 10 items, so remaining media are sent in order without repeating the post text. Original files are split at the same limit when enabled. X/Twitter GIFs still use the source MP4 without conversion to `.gif`.

Each network operation, including DNS and TLS setup, has a 60-second limit; uploads to Telegram get extra time by file size, up to 300 seconds. A timeout stops the job and removes temporary files. Sources and video-quality fallbacks share `MEDIA_FETCH_SECONDS` (240 seconds by default); changing sources does not reset it. Missing media get one selective recovery pass when source order can be matched. The error notice gets one attempt of up to 5 seconds and may not arrive if Telegram is unreachable. Several healthy transfers may take more than a minute in total. When a fully delivered post is requested again within 6 hours, the Bot reuses the files Telegram already stores instead of downloading and uploading them again; if reuse fails, it fetches the post normally. This record lives in memory only and is cleared on restart.

Delivery is saved after each confirmed batch. After a restart, the bot sends the remaining batches without charging again if the confirmed batches still match. If they do not match, it stops that stage and shows a notice. An interruption before Telegram confirms delivery or before progress is saved can still cause duplicates. Startup begins intake before synchronizing menus and descriptions in the background. Deployment completes only after workers start and the first successful poll is confirmed.

Usage overview shows today, 7 days and 30 days, including today and following the configured daily reset time. Active users are counted once per period. Daily totals are kept for 30 days; incomplete history includes only recorded usage.

At startup and then every 24 hours, the bot checks the accounts on its list with `getChat` and removes the user data and pending requests of deleted accounts. It also removes initialized users whose quota is 0, who have no pending request, and whose last appearance and quota change were both more than 7 days ago; they are added again when they return. A restart does not bring the next check forward. The owner, administrators, blocked users and users with unfinished jobs are kept. Users with a quota are also kept even if they cannot be found, have been inactive or have blocked the bot. If any lookup fails because of the network or Telegram, nobody is removed in that round and it is retried an hour later.

Runtime status shows traffic for the bot and its downloaders over the last 24 hours, estimated by minute and retained across restarts. It indicates when less than 24 hours of data are available. If counters are unavailable, it does not substitute server-wide traffic. This requires systemd's `IPAccounting=yes`.

### Maintain and verify

Back up settings and state and make sure there are no unsaved local changes, then update main in the existing repository directory:

```sh
git switch main
git pull --ff-only
sudo bash deploy.sh
```

Deployment tests the candidate and saves a copy of the installed program before waiting for accepted jobs to finish, then restarts while preserving settings and user data. A drain timeout cancels the update and resumes intake; a failed switch rolls back the program. This is a short-stop update, not in-process code replacement. For maintenance, `sudo x-tweet-bot-config drain` pauses intake and waits up to 10 minutes for jobs to finish. After success, intake stays paused for a 120-second handoff window, then resumes automatically. `sudo x-tweet-bot-config resume` resumes it early or cancels a pending manual request. During deployment, an exclusive lock prevents another `reload` or `resume` from interrupting the switch. If Git cannot fast-forward, resolve the differences without resetting local changes. The installer rejects changed files with an unchanged version number; check the source rather than forcing an overwrite.

Check the service and logs with `systemctl status x-tweet-telegram-bot.service` and `sudo journalctl -u x-tweet-telegram-bot.service -n 50 --no-pager`. Redact private information before sharing logs.

This repository does not include cross-server backups. `export-access` can export permissions and the default quota without stopping the bot, but does not include names, languages, usage or credentials. `import-access` requires the service to be fully stopped (`inactive` or `failed`, with `MainPID=0`) and will not overwrite newer data.

For full recovery, back up environment settings and state from the same point in time, preserving file ownership and permissions. Never overwrite data while the bot is running. Credentials, user data and recovery files kept after corruption are not automatically deleted to reclaim disk space; user data is removed only by the daily check described above.

Install the dependencies in `requirements.txt`, then run `python3 -m unittest -q test_bot.py`. Tests use a temporary state directory and never touch an installed service's data on the same host. After deployment, check the service and state, then test downloading. Replace the URL on the second line with a real public post containing text and media:

```sh
sudo /opt/x-tweet-telegram-bot/verify_deploy.sh
sudo env TEST_URL='https://x.com/example/status/123456789' /opt/x-tweet-telegram-bot/verify_deploy.sh
```

The download check uses no cookies, sends no Telegram messages and removes its temporary files afterwards. Finally, confirm text and media reception in Telegram.

Bot source © 2026 kk311intl is licensed under [GPL-3.0-only](LICENSE). The separate downloader, `video_downloader.py`, uses [GPL-2.0-or-later](LICENSE.downloader) and runs as a subprocess. Dependencies retain their upstream licenses; check their requirements when redistributing a bundled build.
