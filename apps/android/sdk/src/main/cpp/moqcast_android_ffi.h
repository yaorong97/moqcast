#pragma once
#include <jni.h>

JNIEXPORT jstring JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSdkVersion(JNIEnv*, jclass);
JNIEXPORT jlong JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeCreate(JNIEnv*, jclass, jstring, jobject);
JNIEXPORT jboolean JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSendVideo(JNIEnv*, jobject, jlong, jbyteArray, jlong, jlong, jboolean, jobject);
JNIEXPORT jboolean JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSendAudio(JNIEnv*, jobject, jlong, jbyteArray, jlong, jlong, jobject);
JNIEXPORT jint JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeMediaRateTargetBps(JNIEnv*, jobject, jlong);
JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeSetAppliedVideoBitrateBps(JNIEnv*, jobject, jlong, jint);
JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidPublisher_nativeFinish(JNIEnv*, jobject, jlong);
JNIEXPORT jlong JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeCreate(JNIEnv*, jclass, jstring, jobject);
JNIEXPORT jint JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeNext(JNIEnv*, jobject, jlong, jobject, jobject);
JNIEXPORT jboolean JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeRequestKeyframe(JNIEnv*, jobject, jlong, jstring, jstring, jobject);
JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeFinish(JNIEnv*, jobject, jlong);

JNIEXPORT void JNICALL Java_com_moqcast_sdk_MoqCastAndroidSubscriber_nativeCancel(JNIEnv*, jobject, jlong);
