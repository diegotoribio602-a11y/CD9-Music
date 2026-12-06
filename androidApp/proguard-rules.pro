# Preserve retrace and source-context metadata. Libraries provide their own
# consumer rules; app code is referenced directly or rooted by the manifest.
-keepattributes SourceFile,LineNumberTable

# Keep real class and method names so user-submitted crash reports are readable
# without the private R8 mapping. Shrinking and optimization stay enabled.
-dontobfuscate

# Ktor's optional IntelliJ debugger detector references desktop-only JMX APIs.
-dontwarn java.lang.management.ManagementFactory
-dontwarn java.lang.management.RuntimeMXBean

# Ktor 3.6.0's unused named-module loader and receive(KClass) overload.
# Keep this list narrow so new reflection helper classes fail the release build.
-dontwarn kotlin.reflect.full.KCallables
-dontwarn kotlin.reflect.full.KClasses
-dontwarn kotlin.reflect.full.KClassifiers
-dontwarn kotlin.reflect.jvm.ReflectJvmMapping

# ScrobbleManager uses coroutine lambdas that R8 may strip as unreachable.
-keep class com.metrolist.shared.scrobble.ScrobbleManager$** { *; }

# Eminem Music: la radio solo-Eminem y los enlaces a Spotify/Deezer usan
# lambdas (remember + scope.launch + callbacks) que R8 quita como
# inalcanzables, igual que ScrobbleManager. Sin estas reglas la radio y
# los enlaces no llegan al APK aunque el codigo compile.
-keep class com.metrolist.shared.playback.EminemRadio { *; }
-keep class com.metrolist.shared.playback.EminemRadio$* { *; }
-keep class com.metrolist.shared.constants.Eminem { *; }
-keep class com.metrolist.shared.ui.mobile.MobileDetailScreensKt { *; }
-keep class com.metrolist.shared.ui.mobile.MobileDetailScreensKt$* { *; }
