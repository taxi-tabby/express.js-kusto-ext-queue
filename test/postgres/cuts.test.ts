import { cuts } from '../contract/cuts';
import { on } from '../support/brokers';

on('postgres', cuts);
