---
translation_status: translated
---

# Küme Dağıtımını Yükseltme { #upgrade-a-cluster-deployment }

GPUStack, çalışan düğümlerini [kümeler](../user-guide/cluster-management.md) halinde düzenler. Bu sayfa, GPUStack sunucusu yükseltildikten sonra bir kümenin çalışan dağıtımının yükseltilmesini kapsar.

!!! note

    1. Önce GPUStack **server**'i yükseltin (bkz. [Docker](docker.md) aracılığıyla yükseltme veya [Helm](helm.md) aracılığıyla yükseltme), ardından küme dağıtımlarını yükseltin.

    2. Bir çalışanı sunucuyla **aynı sürüm**'e yükseltin. `main`(dev) veya sürüm adayı(rc) çalışan imajını kararlı bir sunucuyla karıştırmayın.

Desteklenen kümeler (**Kubernetes**, **Docker**, **DigitalOcean** ve **Shuihua**) için işçileri doğrudan GPUStack kullanıcı arayüzünden yükseltebilirsiniz. Herhangi bir kümeyi aşağıdaki sağlayıcıya özel manuel adımlarla da yükseltebilirsiniz; bu adımlar kümenin başlangıçtaki dağıtım yöntemini yansıtır (bkz. [Küme Yönetimi](../user-guide/cluster-management.md)).

## Kullanıcı Arayüzünden Yükseltme { #upgrade-from-the-ui }

GPUStack sunucusu, arayüzden başlatılan küme yükseltmelerini orkestre eder: önce hedef imajı işçilere önceden çeker, ardından geçiş yapan her düğümü yeni model planlamasını engellemek için bakım moduna alarak işçileri toplu gruplar hâlinde (varsayılan olarak tek tek) değiştirir.

!!! note

    Yeni imaja geçiş sırasında her işçi yaklaşık **20 ila 30 saniye** çevrimdışı kalır. Tek replikalı modeller bu süre boyunca kısa süreliğine kullanılamaz.

Kullanıcı arayüzünden yükseltme başlatmak için:

1. `Clusters` sayfasına gidin. `Yükseltme` sütunu her kümede kaç düğümün yükseltilebileceğini (örneğin `3 düğümden 2 tanesi yükseltilebilir`) ve yükseltme başladıktan sonra canlı ilerlemeyi gösterir.
2. İşlemler sütunundaki üç nokta düğmesine (`...`) tıklayın ve `Yükselt` seçeneğini seçin. Aynı toplu ayarlarla birden fazla kümeyi yükseltmek için listeden ilgili kümeleri seçip toplu `Yükselt` eylemini kullanın.
3. Canlı önizlemeyi (hedef sürüm ve imaj, düğüm özeti, elle yükseltilmesi gereken düğümler ve düğüm seçimi) inceleyin ve dağıtım seçeneklerini belirleyin:
    - **Aynı anda yükseltilecek düğüm sayısı**: aynı anda değiştirilecek düğüm sayısı (varsayılan `1`, aralık `1`–`50`).
    - **Şu kadar düğüm başarısız olunca duraklat**: bu kadar düğüm hata verdiğinde mevcut grup tamamlandıktan sonra yükseltmeyi otomatik duraklatır (varsayılan `1`, aralık `0`–`100`; `0` otomatik duraklatmayı kapatır).
    - Kümede etiketli bir özel işçi imajı (`image_name_override`) tanımlıysa, ilk düğüm imajı çektikten sonra GPUStack yalnızca etiketi hedef sürüme günceller; böylece sonradan ölçeklenen yeni düğümler de yeni sürümü kullanır. Digest (`@sha256:...`) ile sabitlenmiş imajlar otomatik yükseltilemez; önce etiketli bir referansa geçirin.
4. Başlatmak için `Yükselt` düğmesine tıklayın. Genel ilerlemeyi, düğüm bazlı durumları ve günlük sonlarını (en fazla 8 KB) yükseltme çekmecesinden veya küme ayrıntısındaki işçi tablosunun `Yükseltme durumu` sütunundan izleyebilirsiniz.

### Kubernetes { #kubernetes }

**Ön koşullar**

- İşçilerin **v2.2.3 veya üzeri** ve çözümlenebilir bir sürüm çalıştırması gerekir; daha eski veya çözümlenemeyen sürümler elle yükseltilmelidir.
- Mevcut bir Kubernetes kümesi arayüzden ilk kez yükseltilirken dağıtım parametreleri kümede kayıtlı değilse ve `gpustack-bootstrap` ConfigMap kaynağından okunamıyorsa, önizleme sizden **GPU üreticileri**, **CPU işçilerini çalıştır** ve **Sunucu adresi** alanlarını doğrulamanızı ister. Bu adım, manifestler yeniden oluşturulurken GPU işçi DaemonSet kaynaklarının dışarıda kalmasını önler ve onaylanan değerler sonraki yükseltmeler için kaydedilir.

**Yükseltme sırasında neler olur**

1. **Tüm düğümlerde imaj ön çekimi**: Çalışan hiçbir işçiye dokunmadan önce GPUStack, hedef imajı seçili tüm işçi düğümlerine paralel olarak çeker (düğüm başına 30 dakika zaman aşımı ve 1 otomatik yeniden deneme). İmajı çekemeyen düğümler çalışan işçilerini kesintiye uğratmadan `Atlandı` (`pull_failed`) olarak işaretlenir. Ön çekim sırasında iptal etmek geçici çekme iş yüklerini sıfır kesintiyle temizler (indirilen imajlar düğümlerde önbellekte kalır).
2. **`OnDelete` ile manifest uygulama**: Ön çekim tamamlandığında sunucu, kümenin Helm sürümünü hedef imajla günceller ve Kubernetes'in tüm düğümleri aynı anda yenilemesini önlemek için işçi DaemonSet güncelleme stratejisini `OnDelete` olarak ayarlar. Bu adım başarısız olursa hiçbir işçi Pod'u değiştirilmeden yükseltme durur.
3. **Düğüm bazlı kontrollü geçiş**: Her grupta sunucu ilgili işçiyi bakım moduna alır ve işçi Pod'unu siler. İşçi, devam eden proxy ve tünel bağlantılarını en fazla 30 saniye boyunca boşaltır (`terminationGracePeriodSeconds: 45` sn), Kubernetes önbellekteki imajla aynı düğümde Pod'u yeniden oluşturur ve işçi yeniden kaydolup **60 saniye** boyunca kesintisiz `/readyz` yanıtı verdikten sonra yükseltildi olarak işaretlenir ve önceki bakım durumu geri yüklenir.

!!! warning

    - **Kubernetes'te düğüm bazlı otomatik geri alma yoktur**: DaemonSet şablonları düğümler arasında paylaşıldığı için başarısız bir düğüm tek başına geri alınmaz. **Yeniden deneme başarılı olana (veya elle müdahale edilene) kadar başarısız Kubernetes düğümünde çalışan bir işçi bulunmaz**.
    - **Küme yakınsayana kadar `OnDelete` etkin kalır**: Yükseltme duraklatılır, iptal edilir, başarısız olur veya atlanan düğümlerle biterse, sonraki manifest uygulamalarında yükseltilmemiş veya atlanan düğümlerin istemsizce yenilenmemesi için işçi DaemonSet kaynakları `OnDelete` stratejisinde kalır. Yükseltme atlanan düğüm olmadan tamamlandığında veya tüm hazır işçiler hedef sürüme ulaştığında, bir sonraki manifest uygulamasında standart `RollingUpdate` stratejisine otomatik olarak dönülür.

### Docker ve Bulut Sağlayıcıları { #docker-and-cloud-providers }

**Docker**, **DigitalOcean** ve **Shuihua** kümeleri için geçerlidir.

**Ön koşullar**

- İşçilerin yerleşik kendi kendini yükseltme desteğine sahip **v2.2.3 veya üzeri** bir sürümde çalışması gerekir. Bu desteğe sahip olmayan daha eski işçiler için ana makinede tek seferlik bir komut çalıştırılmalıdır (bkz. [Eski Docker İşçileri](#legacy-docker-workers)).
- Her işçi bir Docker konteyneri içinde çalışmalı, Docker daemon soketine (`/var/run/docker.sock` veya `DOCKER_HOST`) erişebilmeli ve kendi konteynerini bulup inceleyebilmelidir.
- Aşağıdaki dört konteyner kurulumunda yerinde otomatik yükseltme **desteklenmez** (bu işçiler elle yükseltilecek olarak listelenir ve aşağıdaki manuel adımlarla yükseltilmelidir):
    1. **Docker Compose** veya **Docker Swarm** tarafından yönetilen işçi konteynerleri.
    2. **`--rm`** (`AutoRemove`) ile başlatılan işçi konteynerleri.
    3. **Host dışı (bridge) bir ağda** işçi portunu (varsayılan `10150`) yayınlayan konteynerler.
    4. **Sabit IP adresi** yapılandırılmış veya **birden fazla Docker ağına** bağlı konteynerler.

**Yükseltme sırasında neler olur**

1. **İmaj ön çekimi**: Bakım moduna geçmeden önce aynı anda en fazla **3 işçi** hedef imajı arka planda çeker (30 dakika zaman aşımı). Çekim başarısız olursa işçi durdurulmadan `Atlandı` (`pull_failed`) olarak işaretlenir.
2. **Konteyner devri**: Düğümün sırası geldiğinde sunucu işçiyi bakım moduna alır ve geçiş komutunu gönderir. Eski işçi; ortam değişkenlerini, argümanları, birimleri (anonim birimler dâhil), ana makine ayarlarını ve yeniden başlatma politikasını koruyarak hedef imajla yeni bir konteyner oluşturup başlatır ve devir süresince kendi yeniden başlatma politikasını geçici olarak devre dışı bırakır.
    - Yeni konteyner **10 saniye** içinde kapanırsa veya **5 dakika** içinde devralmazsa, eski işçi yeni konteyneri siler, kendi yeniden başlatma politikasını geri yükler ve sıfır kesintiyle hizmet vermeye devam eder.
    - Aksi hâlde yeni konteyner eski konteyneri durdurur (60 saniye durdurma zaman aşımı, zorla sonlandırmadan önce en fazla 90 saniye bekleme; eski işçi 35 saniyelik s6 süresi içinde en fazla 30 saniye boyunca devam eden istekleri boşaltır), işçi ve metrik portlarının boş olduğunu doğrular, eski konteyneri `<konteyner-adı>-prev-<zaman-damgası>` olarak yeniden adlandırır, kendini `<konteyner-adı>` yapar, `<data_dir>/worker_token` üzerinde özel kilit alır ve normal şekilde başlar.
    - Yeni işçi hedef sürümde yeniden kaydolup **60 saniye** boyunca `/readyz` durumunu koruduğunda sunucu düğümü yükseltildi olarak işaretler ve önceki bakım durumunu geri yükler.
3. **Önceki konteynerin 7 gün saklanması**: Durdurulan `<konteyner-adı>-prev-<zaman-damgası>` konteyneri ana makinede **7 gün** saklanır; süresi dolduktan sonra işçi başlatıldığında ve günde bir kez otomatik olarak silinir.
4. **Otomatik geri alma (10 dakikalık pencere)**:
    - Eski konteyner çıktıktan sonra `10150` veya metrik portu hâlâ başka bir süreç tarafından tutuluyorsa yeni konteyner hemen önceki konteyneri yeniden başlatır (`port_in_use`).
    - Yeni işçi devralmadan sonra **10 dakika** boyunca sunucuya kaydolamazsa veya **10 dakika içinde 3 kez yeniden başlarsa** (crash-loop), kendini otomatik olarak `<konteyner-adı>-failed-<zaman-damgası>` biçiminde yeniden adlandırır, `<konteyner-adı>-prev-<zaman-damgası>` konteynerini eski adına ve yeniden başlatma politikasına geri döndürüp önceki sürümü başlatır (`rolled_back`).

!!! warning

    Konteyner devrinden sonraki **10 dakikalık pencere** içinde **her başlatma yeniden başlatma sayacına eklenir**. Bu 10 dakika içinde ana makineyi yeniden başlatmak veya işçi konteyneri üzerinde elle iki kez `docker restart` çalıştırmak, `-prev-` konteynerine otomatik geri almayı tetikleyebilir.

**Elle geri alma (10 dakikadan sonra)**

Devralmadan 10 dakikadan daha uzun süre sonra bir sorun ortaya çıkarsa (otomatik geri alma artık tetiklenmez), ana makinede saklanan `-prev-` konteynerine üç adımda dönebilirsiniz (tam konteyner adını `docker ps -a` ile kontrol edin):

```bash
# 1. Yeni işçi konteynerini durdurun ve adını değiştirerek kenara alın
docker stop gpustack-worker
docker rename gpustack-worker gpustack-worker-failed

# 2. Saklanan önceki konteynerin adını özgün adına döndürün
docker rename gpustack-worker-prev-<timestamp> gpustack-worker

# 3. Yeniden başlatma politikasını geri yükleyin ve başlatın
docker update --restart=unless-stopped gpustack-worker
docker start gpustack-worker
```

### Eski Docker İşçileri { #legacy-docker-workers }

Yerleşik kendi kendini yükseltme özelliği bulunmayan eski sürümlerdeki Docker veya bulut işçileri, önizlemede kopyalanabilir tek seferlik bir komutla birlikte elle yükseltilecek (`worker_too_old`) olarak görünür. Komutu işçi ana makinesinde bir kez çalıştırın:

```bash
docker run --rm -v /var/run/docker.sock:/var/run/docker.sock <target-image> gpustack upgrade --worker <container-name>
```

`<target-image>` yerine sunucunun imajını (örneğin `gpustack/gpustack:vx.y.z`), `<container-name>` yerine mevcut işçi konteyner adını (örneğin `gpustack-worker`) yazın. Komut mevcut konteyneri inceler, durdurur, `<container-name>-prev-<timestamp>` olarak yeniden adlandırır ve aynı ad, argümanlar ve birimlerle yükseltilmiş konteyneri başlatır (oluşturma veya başlatma başarısız olursa otomatik olarak geri alır). Bu tek seferlik yükseltmeden sonra sonraki yükseltmeler kullanıcı arayüzünden yönetilebilir.

### Hata Nedenleri ve Kurtarma { #failure-reasons-and-recovery }

Başarısız düğüm sayısı **Şu kadar düğüm başarısız olunca duraklat** eşiğine ulaştığında (veya başarısız düğümler varken diğer tüm düğümler bittiğinde) yükseltme, mevcut grup tamamlandıktan sonra otomatik olarak duraklatılır. Her düğümün durumunu, hata nedenini ve günlük sonunu görmek için yükseltme çekmecesini açın.

| Neden | Anlamı ve ilk kontrol edilecekler |
| --- | --- |
| `not_ready` | Geçişten sonra düğüm 20 dakika içinde yeniden kaydolmadı veya hazır olmadı (ya da Kubernetes işçi Pod'u bulunamadı). Çekmecedeki günlük sonunu ve düğümü kontrol edin. |
| `crashloop` | Yeni işçi konteyneri veya Pod'u sürekli yeniden başlıyor. Çekmecedeki günlük sonunu ve düğümü kontrol edin. |
| `drift` | Kubernetes üzerinde yükseltme sırasında işçi DaemonSet şablonu dışarıdan (örneğin GitOps veya elle düzenleme ile) değiştirildi ve yükseltme duraklatıldı. Devam etmeden önce dış değişikliği bulup durdurun. |
| `port_in_use` | Docker üzerinde eski konteyner çıktıktan sonra `10150` (veya metrik portu) hâlâ kullanımda olduğu için önceki konteyner yeniden başlatıldı. Portu tutan süreci bulup durdurun. |
| `rolled_back` | Docker üzerinde yeni işçi 10 dakika içinde kaydolamadı veya 10 dakika içinde yeniden başlatma sınırına ulaştığı için önceki sürüme otomatik geri alındı. Sunucu erişimini, sunucu adresini, belirteci ve konteyner günlüklerini kontrol edin. |
| `timeout` | Docker üzerinde işçi 20 dakika boyunca rapor vermedi (veya yeni konteyner 5 dakika içinde devralmadı). İşçi konteynerini ve ana makineyi kontrol edin. |
| `unverifiable` | İşçi tamamlandı bildiriminde bulundu ancak sunucu hedef sürümünü veya hazırlık durumunu doğrulayamadı. Düğümdeki işçinin gerçek durumunu kontrol edin. |
| `switch_failed` | Docker üzerinde devralmadan önce yeni işçi konteynerini oluşturma, başlatma veya ayakta tutma başarısız oldu; eski işçi çevrimiçi kaldı. Günlük sonunu ve ana makine kaynaklarını kontrol edin. |
| `pull_failed` | Hedef imaj çekilemedi veya 30 dakika sonra zaman aşımına uğradı; çalışan işçiye dokunulmadan düğüm `Atlandı` olarak işaretlendi. Kayıt defteri bağlantısını ve kimlik bilgilerini kontrol edip gerekirse yeniden deneyin. |
| `helper_unavailable` | Kubernetes üzerinde küme içi yükseltme iş yükü 30 dakika boyunca rapor vermeden hazır olmadığı için yükseltme başarısız oldu. Küme ad alanındaki Pod olaylarını ve imaj çekme erişimini kontrol edin. |

Yükseltme sürerken veya duraklatılmışken çekmecedeki dört işlemle kurtarma yapabilirsiniz:

- **Yeniden dene** (duraklatılmışken düğüm bazında veya **Başarısızların tümünü yeniden dene**): Başarısız veya atlanan (`pull_failed` ya da operatör tarafından atlanan) bir düğüm için yeni bir deneme başlatır. Kubernetes'te işçi Pod'u tekrar silinir (`pull_failed` için önce imaj ön çekimi yinelenir). Docker'da çevrimiçi bir işçi hemen yeniden dener; çevrimdışı bir işçi yeniden bağlandığında denemeyi çalıştırır (20 dakika dönmezse tekrar zaman aşımına uğrar).
- **Atla** (duraklatılmışken düğüm bazında veya **Tümünü atla ve devam et**): Düğümü operatör tarafından atlandı olarak işaretler ve bakım durumunu geri yükleyerek devam etmenin önünü açar.
- **Devam et** (duraklatılmışken): Kalan grupların yükseltmesini sürdürür. Devam edebilmek için tüm başarısız düğümler yeniden denenmiş veya atlanmış olmalıdır. Başarısız bir işçi sonradan hedef sürümde tekrar hazır hâle gelirse veya kümeden kaldırılırsa sunucu düğümü otomatik olarak yükseltildi ya da atlandı şeklinde işaretler.
- **İptal** (etkin veya duraklatılmışken): Yeni düğümlere görev gönderimini durdurur ve kümeyi serbest bırakır. Zaten yükseltilmiş düğümler yeni sürümde kalır (küme genelinde otomatik geri alma yoktur); daha sonra yeni bir yükseltme başlatıldığında kalan eski sürümlü düğümlerden devam edilir.

Otomatik olarak yükseltilemeyen veya tekrar tekrar başarısız olan düğümleri aşağıdaki sağlayıcıya özel manuel adımlarla yükseltin.

## Docker Kümesi { #docker-cluster }

Docker kümesindeki çalışanlar, kümenin `Add Worker` adımındaki `docker run` komutuyla başlatılan kapsayıcılar olarak çalışır. Yeni imajı çekerek, eski kabı kaldırarak ve onu daha önce olduğu gibi **aynı argümanlar ve hacimlerle** yeniden oluşturarak her bir çalışanı yükseltin:

```bash
docker pull gpustack/gpustack:vx.y.z   # match the server version

docker stop gpustack-worker
docker rm gpustack-worker

docker run -d --name gpustack-worker \
  ... \
  gpustack/gpustack:vx.y.z \
  --server-url http://your_gpustack_server_url \
  --token your_cluster_registration_token \
  --advertise-address your_worker_ip
```

!!! tip

    GPUStack kullanıcı arayüzünden hedef sürüm için güncel bir `docker run` komutu alabilirsiniz: `Clusters` sayfasında kümenin `Add Worker` adımını açın ve oluşturulan `Run command`'i kopyalayın.

### Mevcut Docker Worker'larında İzlemeyi Etkinleştirme { #enable-tracing-on-existing-docker-workers }

Sunucuda yerleşik Tempo etkinleştirildiğinde, yükseltilen Docker Worker'ları `4317` portunu açmadan kimlik doğrulamalı Sunucu API'si üzerinden izleri otomatik olarak iletir. Sunucu ile yerleşik Tempo arasındaki bağlantı karşılıklı TLS gerektirir.

Harici bir alıcıya geçmek için önce Sunucu kapsayıcısını `GPUSTACK_TRACE_OTLP_ENDPOINT=<server-reachable-host>:<port>` ile yeniden oluşturun ve `GPUSTACK_TRACE_INGEST_URL` değişkenini ayarlamayın. Ardından her Worker kapsayıcısını `-e GPUSTACK_TRACE_OTLP_ENDPOINT=<worker-reachable-host>:<port>` ile yeniden oluşturun. Worker kimliğini korumak için mevcut Worker adını ve veri birimini kullanın.

Yükseltmeden sonra örneğe özel iz kimlik bilgilerini almak için mevcut model örneklerini yeniden başlatın.

## Kubernetes Kümesi { #kubernetes-cluster }

Kubernetes kümesindeki çalışanlar, küme kaydı sırasında uygulanan bildirimlerden GPUStack Operatörü tarafından yönetilen DaemonSet'ler olarak dağıtılır. Yükseltmek için yeni sürüm için oluşturulan bildirimleri yeniden uygulayın:

1. `Clusters` sayfasına gidin ve yükseltmek istediğiniz Kubernetes kümesini bulun.
2. İşlemler sütunundaki üç nokta düğmesine tıklayın, ardından `Register Cluster`'ı seçin.
3. `Run command` adımına kadar olan adımları takip edin ve oluşturulan komutu kopyalayın.
4. Komutu, hedef küme için `kubectl`'in kurulu olduğu ve `kubeconfig`'in yapılandırıldığı bir ortamda çalıştırın. Bu, güncellenen bildirimleri yeniden uygular ve Operatör, çalışan DaemonSets'i yeni sürüme aktarır.

Çalışan bölmeleri `Ready`'e ulaştığında küme yeni sürümü çalıştırır.

Yalnızca Worker içeren bir Helm sürümü için oluşturulan kayıt yapılandırmasını yeniden uygulayın veya `tracing.endpoint` değerini Worker'ların ve çıkarım kapsayıcılarının erişebileceği alıcı adresine ayarlayın. Günlük dışa aktarımını `logging.endpoint` üzerinden ayrı olarak yapılandırın. Bkz. [Helm'i Yapılandırma](../user-guide/observability.md#configure-helm).

## Bulut Sağlayıcı Kümesi { #cloud-provider-cluster }

Bulut tarafından sağlanan kümeler için (örneğin, DigitalOcean), her çalışan düğümü, çalışan yapılandırmasını `/var/lib/gpustack/config.yaml`'e yazan ve `/opt/gpustack-run-worker.sh` aracılığıyla bir `gpustack-worker` kapsayıcısını başlatan cloud-init tarafından önyüklenir. Mevcut bir düğümü yükseltmek için SSH'yi kullanın ve aynı yapılandırmayı ve birimleri yeniden kullanarak kapsayıcıyı yeni imajla yeniden oluşturun:

```bash
# SSH into the worker node, then:
NEW_IMAGE=gpustack/gpustack:vx.y.z   # match the server version

docker pull "$NEW_IMAGE"

docker rm -f gpustack-worker

docker run -d --name gpustack-worker \
  -e "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME=gpustack-worker" \
  --restart=unless-stopped \
  --privileged \
  --network=host \
  -v /var/lib/gpustack:/var/lib/gpustack \
  -v /var/run/docker.sock:/var/run/docker.sock \
  "$NEW_IMAGE" \
  --config-file=/var/lib/gpustack/config.yaml
```

!!! note

    **yeni sağlanan** düğümlerin (örneğin, bir çalışan havuzunun ölçeğinin büyütülmesinden) yeni sürümde de ortaya çıkması için, ayrıca kullanıcı arayüzündeki kümenin imaj yapılandırmasını da güncelleyin. Bkz. [Küme Yönetimi](../user-guide/cluster-management.md#operating-worker-pools).
